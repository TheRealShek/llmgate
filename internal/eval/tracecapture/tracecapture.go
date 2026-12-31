// Package tracecapture records sanitized, bounded gateway trace events from GET /v1/trace.
// It is stdlib-only and keeps one-use tickets, bearer tokens, and arbitrary detail text out of artifacts.
package tracecapture

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	// TracePath is the gateway SSE subscription endpoint.
	TracePath = "/v1/trace"
	// TicketHeader carries a one-use trace ticket on a single chat POST.
	TicketHeader = "X-Trace-Ticket"

	StatusComplete    = "complete"
	StatusIncomplete  = "incomplete"
	StatusUnavailable = "unavailable"

	// MaxEvents matches the gateway's bounded per-request event buffer.
	MaxEvents = 128

	maxJSONLRowBytes = 1 << 20
	maxTokenLen      = 256
	maxIdentifierLen = 64
	maxRequestIDLen  = 128

	subscribeTimeout = 5 * time.Second
	drainTimeout     = 2 * time.Second
)

// Event is a sanitized gateway trace decision with microsecond offset from gateway request start.
type Event struct {
	Stage   string `json:"stage"`
	Backend string `json:"backend,omitempty"`
	Attempt int    `json:"attempt,omitempty"`
	Micros  int64  `json:"us"`
}

// Record stores the sanitized gateway trace captured for one scheduled eval request.
type Record struct {
	RunID     string  `json:"run_id"`
	ID        string  `json:"id"`
	RequestID string  `json:"request_id,omitempty"`
	Status    string  `json:"status"`
	ErrorKind string  `json:"error_kind,omitempty"`
	SawEnd    bool    `json:"saw_end"`
	Truncated bool    `json:"truncated,omitempty"`
	Events    []Event `json:"events,omitempty"`
}

// rawEvent matches the JSON payload emitted by internal/trace.
type rawEvent struct {
	Stage   string `json:"stage"`
	Backend string `json:"backend,omitempty"`
	Detail  string `json:"detail,omitempty"`
	Value   int64  `json:"value"`
	Micros  int64  `json:"us"`
}

// Session represents one active GET /v1/trace subscription bound to a single request.
// The ticket is held only in memory for TicketHeader and is never written to artifacts.
type Session struct {
	Ticket string

	cancel   context.CancelFunc
	respBody io.Closer
	done     chan Record
}

// Wait waits up to drainTimeout after the chat request finishes and returns the sanitized record.
func (s *Session) Wait() Record {
	timer := time.NewTimer(drainTimeout)
	defer timer.Stop()

	select {
	case rec := <-s.done:
		s.cancel()
		return rec
	case <-timer.C:
		s.cancel()
		_ = s.respBody.Close()
		return <-s.done
	}
}

// Subscribe opens GET /v1/trace, reads the initial ready event for the one-use ticket,
// and starts a single bounded goroutine to drain sanitized events.
func Subscribe(
	ctx context.Context,
	client *http.Client,
	baseURL *url.URL,
	traceToken, apiKey, runID, reqID string,
) (*Session, Record) {
	rec := Record{RunID: runID, ID: reqID}
	if baseURL == nil || traceToken == "" {
		rec.Status = StatusUnavailable
		rec.ErrorKind = "disabled"
		return nil, rec
	}

	traceURL := baseURL.ResolveReference(&url.URL{Path: TracePath}).String()
	subCtx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(subCtx, http.MethodGet, traceURL, nil)
	if err != nil {
		cancel()
		rec.Status = StatusUnavailable
		rec.ErrorKind = "build_request_error"
		return nil, rec
	}
	req.Header.Set("Authorization", "Bearer "+traceToken)
	req.Header.Set("Accept", "text/event-stream")

	handshakeTimer := time.AfterFunc(subscribeTimeout, cancel)
	resp, err := client.Do(req)
	if err != nil {
		handshakeTimer.Stop()
		cancel()
		rec.Status = StatusUnavailable
		rec.ErrorKind = classifySubscribeErr(ctx, err)
		return nil, rec
	}
	if resp.StatusCode != http.StatusOK {
		handshakeTimer.Stop()
		_ = resp.Body.Close()
		cancel()
		rec.Status = StatusUnavailable
		rec.ErrorKind = fmt.Sprintf("http_%d", resp.StatusCode)
		return nil, rec
	}

	reader := bufio.NewReaderSize(resp.Body, 4096)
	ready, err := readNextEvent(reader)
	handshakeTimer.Stop()
	if err != nil || ready.Stage != "ready" || ready.Detail == "" || len(ready.Detail) > maxTokenLen {
		_ = resp.Body.Close()
		cancel()
		rec.Status = StatusUnavailable
		if err != nil {
			rec.ErrorKind = "missing_ready"
		} else {
			rec.ErrorKind = "invalid_ready"
		}
		return nil, rec
	}

	ticket := ready.Detail
	done := make(chan Record, 1)
	go func() {
		defer close(done)
		defer func() { _ = resp.Body.Close() }()
		done <- drainEvents(reader, rec, ticket, traceToken, apiKey)
	}()

	return &Session{
		Ticket:   ticket,
		cancel:   cancel,
		respBody: resp.Body,
		done:     done,
	}, Record{}
}

func drainEvents(reader *bufio.Reader, rec Record, ticket, traceToken, apiKey string) Record {
	for {
		raw, err := readNextEvent(reader)
		if err != nil {
			rec.Status = StatusIncomplete
			switch {
			case errors.Is(err, io.EOF):
				rec.ErrorKind = "missing_end"
			case errors.Is(err, ErrLineTooLarge):
				rec.ErrorKind = "event_too_large"
			case errors.Is(err, ErrInvalidJSON):
				rec.ErrorKind = "invalid_json"
			default:
				rec.ErrorKind = "stream_closed"
			}
			return rec
		}

		if raw.Stage == "ready" {
			continue
		}
		if raw.Stage == "end" {
			rec.SawEnd = true
			rec.Status = StatusComplete
			return rec
		}
		if len(rec.Events) >= MaxEvents {
			rec.Truncated = true
			rec.Status = StatusIncomplete
			rec.ErrorKind = "event_limit"
			return rec
		}

		ev, reqID, ok := sanitizeEvent(raw, ticket, traceToken, apiKey)
		if !ok {
			continue
		}
		if reqID != "" && rec.RequestID == "" {
			rec.RequestID = reqID
		}
		rec.Events = append(rec.Events, ev)
	}
}

// readNextEvent parses one bounded, delimiter-terminated SSE data frame from the gateway trace stream.
func readNextEvent(reader *bufio.Reader) (rawEvent, error) {
	var data []byte
	hasData := false
	for {
		line, isPrefix, err := reader.ReadLine()
		if isPrefix {
			return rawEvent{}, ErrLineTooLarge
		}
		if err != nil {
			return rawEvent{}, err
		}
		if len(line) == 0 {
			if !hasData {
				continue
			}
			var ev rawEvent
			if err := json.Unmarshal(bytes.TrimSpace(data), &ev); err != nil {
				return rawEvent{}, ErrInvalidJSON
			}
			return ev, nil
		}
		if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			hasData = true
			data = append(data[:0], value...)
		}
	}
}

// knownStages allowlists the exact stage names emitted by llmgate's internal/trace callers.
var knownStages = map[string]struct{}{
	"request": {}, "cache": {}, "lookup": {}, "auth": {},
	"rate": {}, "credit": {}, "attempt": {}, "select": {},
	"wait": {}, "slot": {}, "template": {}, "tokenize": {},
	"count_error": {}, "budget": {}, "reserve": {}, "denied": {},
	"generate": {}, "first": {}, "result": {}, "release": {},
	"log": {}, "log_error": {}, "settle": {}, "settle_error": {},
}

// sanitizeEvent retains only allowlisted gateway stages and safe fields.
func sanitizeEvent(raw rawEvent, ticket, traceToken, apiKey string) (Event, string, bool) {
	stage := strings.TrimSpace(raw.Stage)
	if _, ok := knownStages[stage]; !ok {
		return Event{}, "", false
	}

	ev := Event{
		Stage:   stage,
		Backend: sanitizeIdentifier(raw.Backend),
		Micros:  raw.Micros,
	}
	if stage == "attempt" && raw.Value > 0 {
		ev.Attempt = int(raw.Value)
	}
	if containsSecret(ev.Backend, ticket, traceToken, apiKey) {
		ev.Backend = ""
	}

	var reqID string
	if stage == "request" {
		reqID = sanitizeRequestID(raw.Detail, ticket, traceToken, apiKey)
	}
	return ev, reqID, true
}

func containsSecret(value string, secrets ...string) bool {
	if value == "" {
		return false
	}
	for _, s := range secrets {
		if s != "" && strings.Contains(value, s) {
			return true
		}
	}
	return false
}

func sanitizeIdentifier(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || len(s) > maxIdentifierLen {
		return ""
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.') {
			return ""
		}
	}
	return s
}

func sanitizeRequestID(s string, secrets ...string) string {
	s = strings.TrimSpace(s)
	if s == "" || len(s) > maxRequestIDLen || containsSecret(s, secrets...) {
		return ""
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.' || r == ':') {
			return ""
		}
	}
	return s
}

func classifySubscribeErr(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "timeout"
	}
	return "transport_error"
}

// Sink streams sanitized trace records to a sibling temp file and publishes atomically.
type Sink struct {
	mu       sync.Mutex
	file     *os.File
	tmpName  string
	bw       *bufio.Writer
	enc      *json.Encoder
	firstErr error
}

// NewSink creates a sibling temp JSONL file in the directory of finalPath.
func NewSink(finalPath string) (*Sink, error) {
	dir := filepath.Dir(finalPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create dir %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".traces-*")
	if err != nil {
		return nil, fmt.Errorf("create temp traces file in %s: %w", dir, err)
	}
	bw := bufio.NewWriter(tmp)
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)
	return &Sink{file: tmp, tmpName: tmp.Name(), bw: bw, enc: enc}, nil
}

// Record writes one sanitized trace record, keeping the first encoding error.
func (s *Sink) Record(rec Record) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil || s.firstErr != nil {
		return
	}
	if err := s.enc.Encode(rec); err != nil {
		s.firstErr = fmt.Errorf("stream trace record %q: %w", rec.ID, err)
	}
}

// Finish flushes and atomically renames the temp file into finalPath.
func (s *Sink) Finish(finalPath string) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tmp, tmpName := s.file, s.tmpName
	s.file = nil
	if tmp == nil {
		return nil
	}
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if s.firstErr != nil {
		cleanup()
		return s.firstErr
	}
	if err := s.bw.Flush(); err != nil {
		cleanup()
		return fmt.Errorf("flush %s: %w", tmpName, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close %s: %w", tmpName, err)
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("chmod %s: %w", tmpName, err)
	}
	if err := os.Rename(tmpName, finalPath); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename %s to %s: %w", tmpName, finalPath, err)
	}
	return nil
}

// Abort closes and removes the unpublished temp file.
func (s *Sink) Abort() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return
	}
	_ = s.file.Close()
	_ = os.Remove(s.tmpName)
	s.file = nil
}

// Load reads and strictly decodes a traces.jsonl file.
func Load(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read traces %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), maxJSONLRowBytes)

	records := []Record{}
	for lineNum := 1; scanner.Scan(); lineNum++ {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.DisallowUnknownFields()
		var rec Record
		if err := dec.Decode(&rec); err != nil {
			return nil, fmt.Errorf("traces line %d: %w", lineNum, err)
		}
		var trailing any
		if err := dec.Decode(&trailing); err != io.EOF {
			return nil, fmt.Errorf("traces line %d: unexpected trailing data", lineNum)
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan traces %s: %w", path, err)
	}
	return records, nil
}
