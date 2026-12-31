package evidence

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultInterval is the default delay between sidecar polling cycles.
	DefaultInterval = time.Second
	// DefaultPollTimeout caps each individual HTTP poll request.
	DefaultPollTimeout = 2 * time.Second
	// DefaultMaxResponseBytes caps the bytes read from a metrics or slots response.
	DefaultMaxResponseBytes = int64(2 << 20)

	// KindMetrics identifies a Prometheus /v1/metrics sample.
	KindMetrics = "metrics"
	// KindSlots identifies a llama.cpp /slots sample.
	KindSlots = "slots"

	// StatusOK indicates the poll succeeded and parsed cleanly.
	StatusOK = "ok"
	// StatusTimeout indicates the poll hit its context deadline or network timeout.
	StatusTimeout = "timeout"
	// StatusHTTPError indicates a non-200 HTTP response status.
	StatusHTTPError = "http_error"
	// StatusTransportError indicates a dial or connection error before a response.
	StatusTransportError = "transport_error"
	// StatusParseError indicates an oversized or malformed response body.
	StatusParseError = "parse_error"

	defaultDialTimeout = 2 * time.Second
)

// Config configures the optional HTTP-only sidecar sampler.
type Config struct {
	RunID            string
	MetricsURL       string
	BackendNames     []string
	SlotsURLs        []string
	Interval         time.Duration
	PollTimeout      time.Duration
	MaxResponseBytes int64
	OutputPath       string
}

// Sample records one compact, secret-free sidecar observation anchored to monotonic t0.
type Sample struct {
	RunID      string           `json:"run_id,omitempty"`
	OffsetNS   int64            `json:"offset_ns"`
	Source     string           `json:"source"`
	Kind       string           `json:"kind"`
	Status     string           `json:"status"`
	HTTPStatus *int             `json:"http_status,omitempty"`
	Metrics    *MetricsSnapshot `json:"metrics,omitempty"`
	Slots      *SlotsSnapshot   `json:"slots,omitempty"`
	ErrorKind  string           `json:"error_kind,omitempty"`
}

// MetricsSnapshot holds only bounded numeric gateway counters and gauges from Prometheus text.
type MetricsSnapshot struct {
	Backends         map[string]BackendSnapshot `json:"backends,omitempty"`
	ActiveStreams    *float64                   `json:"active_streams,omitempty"`
	QueueDepth       *float64                   `json:"queue_depth,omitempty"`
	RequestsTotal    *float64                   `json:"requests_total,omitempty"`
	RequestsByStatus map[string]float64         `json:"requests_by_status,omitempty"`
	RejectedTotal    *float64                   `json:"rejected_total,omitempty"`
}

// BackendSnapshot records gauges for explicitly selected names. Missing samples stay absent.
type BackendSnapshot struct {
	Healthy       *float64 `json:"healthy,omitempty"`
	ActiveStreams *float64 `json:"active_streams,omitempty"`
	QueueDepth    *float64 `json:"queue_depth,omitempty"`
}

// SlotsSnapshot holds compact slot occupancy counts extracted from llama.cpp /slots.
type SlotsSnapshot struct {
	Total int `json:"total"`
	Busy  int `json:"busy"`
	Idle  int `json:"idle"`
}

type target struct {
	backendNames []string
	rawURL       string
	source       string
	kind         string
}

// NormalizeAndValidate applies defaults and validates URLs and bounds without mutating external inputs.
func (c *Config) NormalizeAndValidate() error {
	if c.Interval == 0 {
		c.Interval = DefaultInterval
	}
	if c.PollTimeout == 0 {
		c.PollTimeout = DefaultPollTimeout
	}
	if c.MaxResponseBytes == 0 {
		c.MaxResponseBytes = DefaultMaxResponseBytes
	}

	// Set bounds for each poll and the interval between samples.
	if c.Interval <= 0 {
		return fmt.Errorf("%w: interval must be positive", ErrInvalidConfig)
	}
	if c.PollTimeout <= 0 {
		return fmt.Errorf("%w: poll_timeout must be positive", ErrInvalidConfig)
	}
	if c.MaxResponseBytes <= 0 {
		return fmt.Errorf("%w: max_response_bytes must be positive", ErrInvalidConfig)
	}

	// Check each endpoint before opening the output file.
	c.MetricsURL = strings.TrimSpace(c.MetricsURL)
	if c.MetricsURL != "" {
		if _, err := parseAndSanitizeURL(c.MetricsURL); err != nil {
			return fmt.Errorf("%w: metrics_url: %w", ErrInvalidConfig, err)
		}
	}

	cleaned := make([]string, 0, len(c.SlotsURLs))
	for i, raw := range c.SlotsURLs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, err := parseAndSanitizeURL(trimmed); err != nil {
			return fmt.Errorf("%w: slots_urls[%d]: %w", ErrInvalidConfig, i, err)
		}
		cleaned = append(cleaned, trimmed)
	}
	c.SlotsURLs = cleaned

	return nil
}

// Enabled reports whether at least one metrics or slots endpoint is configured.
func (c Config) Enabled() bool {
	return strings.TrimSpace(c.MetricsURL) != "" || len(c.SlotsURLs) > 0
}

// ParseSlotsURLs splits a comma-separated list of /slots URLs, trimming whitespace and skipping empties.
func ParseSlotsURLs(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	urls := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			urls = append(urls, trimmed)
		}
	}
	return urls
}

// Sampler owns a single polling goroutine and streams evidence samples to a sibling temp file.
type Sampler struct {
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	transport *http.Transport

	outputPath string
	file       *os.File
	tmpName    string
	bw         *bufio.Writer
	enc        *json.Encoder
	writeErr   error
	closed     bool
	mu         sync.Mutex
}

// Start validates cfg, opens a temp output file, and launches the bounded polling goroutine anchored to t0.
func Start(ctx context.Context, t0 time.Time, cfg Config) (*Sampler, error) {
	// Validate config and build sanitized polling targets.
	if err := cfg.NormalizeAndValidate(); err != nil {
		return nil, err
	}
	if !cfg.Enabled() {
		return nil, fmt.Errorf("%w: at least one metrics or slots URL is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.OutputPath) == "" {
		return nil, fmt.Errorf("%w: output_path is required", ErrInvalidConfig)
	}

	targets := make([]target, 0, 1+len(cfg.SlotsURLs))
	if cfg.MetricsURL != "" {
		src, err := parseAndSanitizeURL(cfg.MetricsURL)
		if err != nil {
			return nil, fmt.Errorf("%w: metrics_url: %w", ErrInvalidConfig, err)
		}
		targets = append(targets, target{rawURL: cfg.MetricsURL, source: src, kind: KindMetrics, backendNames: cfg.BackendNames})
	}
	for i, raw := range cfg.SlotsURLs {
		src, err := parseAndSanitizeURL(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: slots_urls[%d]: %w", ErrInvalidConfig, i, err)
		}
		targets = append(targets, target{rawURL: raw, source: src, kind: KindSlots})
	}

	// Open a sibling temp file for streaming JSONL output.
	dir := filepath.Dir(cfg.OutputPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create dir %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".evidence-*")
	if err != nil {
		return nil, fmt.Errorf("create temp evidence file in %s: %w", dir, err)
	}

	bw := bufio.NewWriter(tmp)
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)

	// Configure a bounded HTTP client and start the single polling goroutine.
	dialer := &net.Dialer{Timeout: defaultDialTimeout, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext:         dialer.DialContext,
		MaxIdleConns:        len(targets),
		MaxIdleConnsPerHost: 2,
		ForceAttemptHTTP2:   false,
	}
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	pollCtx, cancel := context.WithCancel(ctx)
	s := &Sampler{
		cancel:     cancel,
		transport:  transport,
		outputPath: cfg.OutputPath,
		file:       tmp,
		tmpName:    tmp.Name(),
		bw:         bw,
		enc:        enc,
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.loop(pollCtx, client, t0, cfg, targets)
	}()

	return s, nil
}

// Close stops the sampler, waits for the goroutine to exit, and atomically renames evidence.jsonl into place.
func (s *Sampler) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	// Join the sampler before flushing its last sample.
	s.cancel()
	s.wg.Wait()
	s.transport.CloseIdleConnections()

	tmp := s.file
	tmpName := s.tmpName
	s.file = nil

	// Publish only a complete file with no pending write errors.
	if s.writeErr != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return s.writeErr
	}
	if err := s.bw.Flush(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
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
	if err := os.Rename(tmpName, s.outputPath); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename %s to %s: %w", tmpName, s.outputPath, err)
	}

	return nil
}

// Abort stops the sampler, waits for exit, and removes the temporary file without renaming it.
func (s *Sampler) Abort() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()

	s.cancel()
	s.wg.Wait()
	s.transport.CloseIdleConnections()

	if s.file != nil {
		_ = s.file.Close()
		_ = os.Remove(s.tmpName)
		s.file = nil
	}
}

// loop samples immediately and then on each tick until canceled.
func (s *Sampler) loop(ctx context.Context, client *http.Client, t0 time.Time, cfg Config, targets []target) {
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()

	s.pollAll(ctx, client, t0, cfg, targets)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.pollAll(ctx, client, t0, cfg, targets)
		}
	}
}

// pollAll visits targets in order and retains the first output error for Close.
func (s *Sampler) pollAll(ctx context.Context, client *http.Client, t0 time.Time, cfg Config, targets []target) {
	for _, tgt := range targets {
		if ctx.Err() != nil {
			return
		}
		sample := pollTarget(ctx, client, t0, cfg.RunID, cfg.PollTimeout, cfg.MaxResponseBytes, tgt)
		if s.writeErr != nil {
			continue
		}
		if err := s.enc.Encode(sample); err != nil {
			s.writeErr = fmt.Errorf("encode evidence sample: %w", err)
		}
	}
}

// pollTarget records one bounded probe relative to the start of the measured run.
func pollTarget(ctx context.Context, client *http.Client, t0 time.Time, runID string, timeout time.Duration, maxBytes int64, tgt target) Sample {
	// Anchor sample timestamp to t0 and build the bounded GET request.
	offsetNS := max(int64(0), time.Since(t0).Nanoseconds())
	sample := Sample{
		RunID:    runID,
		OffsetNS: offsetNS,
		Source:   tgt.source,
		Kind:     tgt.kind,
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, tgt.rawURL, nil)
	if err != nil {
		sample.Status = StatusTransportError
		sample.ErrorKind = StatusTransportError
		return sample
	}

	// Execute the poll and reject non-200 or oversized responses.
	resp, err := client.Do(req)
	if err != nil {
		kind := classifyPollError(reqCtx, err)
		sample.Status = kind
		sample.ErrorKind = kind
		return sample
	}
	defer func() { _ = resp.Body.Close() }()

	status := resp.StatusCode
	sample.HTTPStatus = &status
	if status != http.StatusOK {
		sample.Status = StatusHTTPError
		sample.ErrorKind = StatusHTTPError
		return sample
	}

	data, err := readBounded(resp.Body, maxBytes)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
			sample.Status = StatusTimeout
			sample.ErrorKind = StatusTimeout
			return sample
		}
		sample.Status = StatusParseError
		sample.ErrorKind = StatusParseError
		return sample
	}

	// Parse only bounded numeric fields for the target kind.
	switch tgt.kind {
	case KindMetrics:
		snapshot, err := parsePrometheusMetrics(data, tgt.backendNames...)
		if err != nil {
			sample.Status = StatusParseError
			sample.ErrorKind = StatusParseError
			return sample
		}
		sample.Status = StatusOK
		sample.Metrics = &snapshot
	case KindSlots:
		snapshot, err := parseSlots(data)
		if err != nil {
			sample.Status = StatusParseError
			sample.ErrorKind = StatusParseError
			return sample
		}
		sample.Status = StatusOK
		sample.Slots = &snapshot
	default:
		sample.Status = StatusParseError
		sample.ErrorKind = StatusParseError
	}

	return sample
}

// readBounded reads one byte past the limit to detect oversized responses.
func readBounded(r io.Reader, maxBytes int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("response exceeded %d bytes", maxBytes)
	}
	return data, nil
}

// classifyPollError reports a failure category without exposing the target URL.
func classifyPollError(ctx context.Context, err error) string {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return StatusTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return StatusTimeout
	}
	return StatusTransportError
}

// parseAndSanitizeURL validates an HTTP(S) URL without credentials and returns scheme://host/path without query strings.
func parseAndSanitizeURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("must be a valid http or https URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	if u.User != nil {
		return "", fmt.Errorf("must not contain credentials")
	}
	sanitized := &url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}
	return sanitized.String(), nil
}

// parsePrometheusMetrics extracts only bounded numeric gateway gauges and counters without storing raw text or key IDs.
func parsePrometheusMetrics(data []byte, backendNames ...string) (MetricsSnapshot, error) {
	var snap MetricsSnapshot
	sawSupported := false

	// Scan one metric at a time without keeping the full scrape.
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 16*1024), 1<<20)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		name, labels, valStr, ok := splitPrometheusLine(line)
		if !ok {
			return MetricsSnapshot{}, fmt.Errorf("malformed prometheus line")
		}

		// Aggregate supported series without storing individual key labels.
		switch name {
		case "gateway_active_streams", "gateway_queue_depth", "gateway_backend_healthy":
			val, err := parseFiniteFloat(valStr)
			if err != nil {
				return MetricsSnapshot{}, err
			}

			if name == "gateway_active_streams" {
				err = addFloat(&snap.ActiveStreams, val)
			} else if name == "gateway_queue_depth" {
				err = addFloat(&snap.QueueDepth, val)
			}
			if err != nil {
				return MetricsSnapshot{}, err
			}

			// Gateway gauges carry exactly one fixed backend label.
			for _, backend := range backendNames {
				if labels != `backend="`+backend+`"` {
					continue
				}

				if snap.Backends == nil {
					snap.Backends = make(map[string]BackendSnapshot)
				}

				gauges := snap.Backends[backend]
				switch name {
				case "gateway_active_streams":
					gauges.ActiveStreams = &val
				case "gateway_queue_depth":
					gauges.QueueDepth = &val
				case "gateway_backend_healthy":
					gauges.Healthy = &val
				}
				snap.Backends[backend] = gauges
				break
			}
			sawSupported = true
		case "gateway_requests_total":
			val, err := parseFiniteFloat(valStr)
			if err != nil {
				return MetricsSnapshot{}, err
			}
			if err := addFloat(&snap.RequestsTotal, val); err != nil {
				return MetricsSnapshot{}, err
			}
			if status := extractNumericStatusLabel(labels); status != "" {
				if snap.RequestsByStatus == nil {
					snap.RequestsByStatus = make(map[string]float64)
				}
				sum := snap.RequestsByStatus[status] + val
				if math.IsNaN(sum) || math.IsInf(sum, 0) {
					return MetricsSnapshot{}, fmt.Errorf("metric sum overflow")
				}
				snap.RequestsByStatus[status] = sum
			}
			sawSupported = true
		case "gateway_rejected_total":
			val, err := parseFiniteFloat(valStr)
			if err != nil {
				return MetricsSnapshot{}, err
			}
			if err := addFloat(&snap.RejectedTotal, val); err != nil {
				return MetricsSnapshot{}, err
			}
			sawSupported = true
		}
	}

	if err := scanner.Err(); err != nil {
		return MetricsSnapshot{}, err
	}
	if !sawSupported {
		return MetricsSnapshot{}, fmt.Errorf("no supported gateway metrics found")
	}

	return snap, nil
}

// splitPrometheusLine separates the metric name, labels and value from a sample.
func splitPrometheusLine(line string) (name, labels, valStr string, ok bool) {
	var rest string
	if braceIdx := strings.IndexByte(line, '{'); braceIdx >= 0 {
		closeIdx := strings.LastIndexByte(line, '}')
		if closeIdx <= braceIdx {
			return "", "", "", false
		}
		name = line[:braceIdx]
		labels = line[braceIdx+1 : closeIdx]
		rest = strings.TrimSpace(line[closeIdx+1:])
	} else {
		spaceIdx := strings.IndexAny(line, " \t")
		if spaceIdx <= 0 {
			return "", "", "", false
		}
		name = line[:spaceIdx]
		rest = strings.TrimSpace(line[spaceIdx+1:])
	}

	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return "", "", "", false
	}
	return name, labels, fields[0], true
}

// extractNumericStatusLabel skips escaped label values while looking for an HTTP status.
func extractNumericStatusLabel(labels string) string {
	// Read one quoted label at a time, including escaped characters.
	for i := 0; i < len(labels); {
		for i < len(labels) && (labels[i] == ' ' || labels[i] == '\t' || labels[i] == ',') {
			i++
		}
		keyStart := i
		for i < len(labels) && labels[i] != '=' {
			i++
		}
		if i >= len(labels) {
			return ""
		}
		key := strings.TrimSpace(labels[keyStart:i])
		i++ // skip '='
		for i < len(labels) && (labels[i] == ' ' || labels[i] == '\t') {
			i++
		}
		if i >= len(labels) || labels[i] != '"' {
			return ""
		}
		i++ // skip opening '"'
		valStart := i
		for i < len(labels) && labels[i] != '"' {
			if labels[i] == '\\' && i+1 < len(labels) {
				i += 2
				continue
			}
			i++
		}
		if i >= len(labels) {
			return ""
		}
		val := labels[valStart:i]
		i++ // skip closing '"'

		// Keep only a short numeric status value.
		if key != "status" {
			continue
		}
		if len(val) == 0 || len(val) > 3 {
			return ""
		}
		for _, r := range val {
			if r < '0' || r > '9' {
				return ""
			}
		}
		return val
	}
	return ""
}

// parseFiniteFloat excludes infinities and NaN from the recorded evidence.
func parseFiniteFloat(s string) (float64, error) {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid metric value %q", s)
	}
	return v, nil
}

// addFloat accumulates a sample without treating an absent measurement as zero.
func addFloat(dst **float64, delta float64) error {
	if *dst == nil {
		v := delta
		*dst = &v
		return nil
	}
	sum := **dst + delta
	if math.IsNaN(sum) || math.IsInf(sum, 0) {
		return fmt.Errorf("metric sum overflow")
	}
	**dst = sum
	return nil
}

type rawSlot struct {
	IsProcessing *bool `json:"is_processing"`
	State        *int  `json:"state"`
}

// parseSlots counts busy slots using the processing flag or the older numeric state.
func parseSlots(data []byte) (SlotsSnapshot, error) {
	var raw []*rawSlot
	if err := json.Unmarshal(data, &raw); err != nil {
		return SlotsSnapshot{}, fmt.Errorf("decode slots json: %w", err)
	}
	if raw == nil {
		return SlotsSnapshot{}, fmt.Errorf("slots payload must be a JSON array")
	}

	busy := 0
	for i, slot := range raw {
		if slot == nil {
			return SlotsSnapshot{}, fmt.Errorf("slots[%d] must be a JSON object", i)
		}
		if slot.IsProcessing != nil {
			if *slot.IsProcessing {
				busy++
			}
			continue
		}
		if slot.State != nil {
			if *slot.State != 0 {
				busy++
			}
			continue
		}
		return SlotsSnapshot{}, fmt.Errorf("slots[%d] missing is_processing or state", i)
	}

	return SlotsSnapshot{
		Total: len(raw),
		Busy:  busy,
		Idle:  len(raw) - busy,
	}, nil
}
