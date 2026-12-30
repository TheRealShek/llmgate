package parse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/therealshek/llmgate/internal/eval/schema"
)

const (
	// DefaultMaxResponseBytes caps total bytes read from one JSON or SSE response.
	DefaultMaxResponseBytes = 4 << 20
	// DefaultMaxSSELineBytes caps a single SSE line before marking the stream truncated.
	DefaultMaxSSELineBytes = 256 << 10
	// DefaultMaxSSEEventBytes caps combined data fields for one SSE event.
	DefaultMaxSSEEventBytes = 256 << 10
	// DefaultMaxErrorBodyBytes caps error body reads used solely to extract error.code.
	DefaultMaxErrorBodyBytes = 16 << 10

	maxErrorCodeLen = 64
)

// Limits bounds bytes buffered from HTTP responses and SSE streams.
type Limits struct {
	MaxResponseBytes  int64
	MaxSSELineBytes   int64
	MaxSSEEventBytes  int64
	MaxErrorBodyBytes int64
}

// DefaultLimits returns conservative memory bounds for client evaluation parsing.
func DefaultLimits() Limits {
	return Limits{
		MaxResponseBytes:  DefaultMaxResponseBytes,
		MaxSSELineBytes:   DefaultMaxSSELineBytes,
		MaxSSEEventBytes:  DefaultMaxSSEEventBytes,
		MaxErrorBodyBytes: DefaultMaxErrorBodyBytes,
	}
}

// Normalize fills zero or negative limits with defaults.
func (l Limits) Normalize() Limits {
	if l.MaxResponseBytes <= 0 {
		l.MaxResponseBytes = DefaultMaxResponseBytes
	}
	if l.MaxSSELineBytes <= 0 {
		l.MaxSSELineBytes = DefaultMaxSSELineBytes
	}
	if l.MaxSSEEventBytes <= 0 {
		l.MaxSSEEventBytes = DefaultMaxSSEEventBytes
	}
	if l.MaxErrorBodyBytes <= 0 {
		l.MaxErrorBodyBytes = DefaultMaxErrorBodyBytes
	}

	return l
}

// Response holds protocol-level findings independently of HTTP status.
type Response struct {
	ClientStatus       string
	ProtocolErrorKind  string
	TransportErrorKind string
	ErrorCode          string
	FinishReason       string
	SawDone            bool
	SawNonemptyText    bool
	SawTerminalError   bool
	FirstTextNS        *int64
	LastTextNS         *int64
	ContentEventCount  int
	MaxContentGapNS    *int64
	PromptTokens       *int64
	CompletionTokens   *int64
	Timings            *schema.Timings
	ResponseBytes      int64
}

// ErrorCode extracts a sanitized error.code from a bounded JSON error body.
// It never returns raw response text, error messages, or arbitrary strings.
func ErrorCode(r io.Reader, maxBytes int64) string {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxErrorBodyBytes
	}

	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil || int64(len(data)) > maxBytes {
		return ""
	}

	return extractErrorCode(data)
}

// extractErrorCode reads error.code from a JSON object if present and safe for reporting.
func extractErrorCode(data []byte) string {
	var envelope struct {
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil || len(envelope.Error) == 0 {
		return ""
	}

	var detail struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(envelope.Error, &detail); err != nil {
		return ""
	}

	return sanitizeCode(detail.Code)
}

// sanitizeCode accepts short identifier-like error codes and drops unexpected characters.
func sanitizeCode(code string) string {
	code = strings.TrimSpace(code)
	if code == "" || len(code) > maxErrorCodeLen {
		return ""
	}

	for _, r := range code {
		isLower := r >= 'a' && r <= 'z'
		isUpper := r >= 'A' && r <= 'Z'
		isDigit := r >= '0' && r <= '9'
		if !isLower && !isUpper && !isDigit && r != '_' && r != '-' && r != '.' {
			return ""
		}
	}

	return code
}

// JSONResponse parses a bounded non-streaming chat completion body.
// It keeps usage and llama.cpp timings strictly separate with no fallback between them.
func JSONResponse(ctx context.Context, r io.Reader, limits Limits) Response {
	limits = limits.Normalize()
	var res Response

	// Read one bounded reply before decoding any fields.
	data, err := readBoundedAll(r, limits.MaxResponseBytes)
	res.ResponseBytes = int64(len(data))
	if err != nil {
		if errors.Is(err, errResponseTooLarge) {
			res.ClientStatus = schema.ClientStatusProtocolError
			res.ProtocolErrorKind = "response_too_large"
			return res
		}
		return classifyReadError(ctx, res, err)
	}

	var payload struct {
		Choices []struct {
			Index   *int `json:"index"`
			Message struct {
				Content *string `json:"content"`
			} `json:"message"`
			FinishReason *string `json:"finish_reason"`
		} `json:"choices"`
		Usage   json.RawMessage `json:"usage"`
		Timings json.RawMessage `json:"timings"`
		Error   json.RawMessage `json:"error"`
	}

	if err := json.Unmarshal(data, &payload); err != nil {
		res.ClientStatus = schema.ClientStatusProtocolError
		res.ProtocolErrorKind = "invalid_json"
		return res
	}

	// Read backend errors and usage before checking the answer.
	if hasJSONError(payload.Error) {
		res.SawTerminalError = true
		res.ErrorCode = extractErrorCode(data)
	}

	res.PromptTokens, res.CompletionTokens = parseUsage(payload.Usage)
	res.Timings = parseTimings(payload.Timings)

	if len(payload.Choices) > 1 {
		res.ClientStatus = schema.ClientStatusProtocolError
		res.ProtocolErrorKind = "multiple_choices"
		return res
	}
	if len(payload.Choices) == 1 {
		choice := payload.Choices[0]
		if choice.Index != nil && *choice.Index != 0 {
			res.ClientStatus = schema.ClientStatusProtocolError
			res.ProtocolErrorKind = "invalid_choice_index"
			return res
		}
		if choice.Message.Content != nil && *choice.Message.Content != "" {
			res.SawNonemptyText = true
		}
		if choice.FinishReason != nil && *choice.FinishReason != "" {
			reason, ok := sanitizeFinishReason(*choice.FinishReason)
			if !ok {
				res.ClientStatus = schema.ClientStatusProtocolError
				res.ProtocolErrorKind = "invalid_finish_reason"
				return res
			}
			res.FinishReason = reason
		}
	}

	if res.SawTerminalError {
		res.ClientStatus = schema.ClientStatusProtocolError
		res.ProtocolErrorKind = "terminal_error"
		return res
	}
	if len(payload.Choices) == 0 || !res.SawNonemptyText {
		res.ClientStatus = schema.ClientStatusProtocolError
		res.ProtocolErrorKind = "empty_content"
		return res
	}
	if res.FinishReason == "" {
		res.ClientStatus = schema.ClientStatusProtocolError
		res.ProtocolErrorKind = "missing_finish_reason"
		return res
	}

	res.ClientStatus = schema.ClientStatusOK
	return res
}

// SSEResponse parses a bounded SSE stream, recording monotonic content event offsets.
// Event timestamps reflect SSE framing arrival, not per-token ITL or TPOT.
func SSEResponse(ctx context.Context, r io.Reader, limits Limits, nowNS func() int64) Response {
	limits = limits.Normalize()
	parser := sseParser{
		limits: limits,
		nowNS:  nowNS,
	}

	// Feed the parser until a terminal marker, a protocol error or EOF.
	buf := make([]byte, 16<<10)
	var readErr error
	for {
		n, err := r.Read(buf)
		if n > 0 {
			parser.feedChunk(buf[:n])
			if parser.res.SawDone || parser.protocolErr != "" {
				break
			}
		}

		if err != nil {
			readErr = err
			break
		}
	}

	// EOF on a partial line without a trailing blank line must not emit a complete event.
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return classifyReadError(ctx, parser.res, readErr)
	}

	if parser.protocolErr != "" {
		parser.res.ClientStatus = schema.ClientStatusProtocolError
		parser.res.ProtocolErrorKind = parser.protocolErr
		return parser.res
	}

	if len(parser.line) > 0 || parser.lineOverflow {
		parser.res.ClientStatus = schema.ClientStatusProtocolError
		parser.res.ProtocolErrorKind = "truncated_line"
		return parser.res
	}

	// A blank line after the final data event may be omitted only if we already saw [DONE].
	if parser.res.SawTerminalError {
		parser.res.ClientStatus = schema.ClientStatusProtocolError
		parser.res.ProtocolErrorKind = "terminal_error"
		return parser.res
	}
	if !parser.res.SawDone {
		parser.res.ClientStatus = schema.ClientStatusProtocolError
		parser.res.ProtocolErrorKind = "missing_done"
		return parser.res
	}
	if !parser.res.SawNonemptyText {
		parser.res.ClientStatus = schema.ClientStatusProtocolError
		parser.res.ProtocolErrorKind = "empty_content"
		return parser.res
	}
	if parser.res.FinishReason == "" {
		parser.res.ClientStatus = schema.ClientStatusProtocolError
		parser.res.ProtocolErrorKind = "missing_finish_reason"
		return parser.res
	}

	parser.res.ClientStatus = schema.ClientStatusOK
	return parser.res
}

type sseParser struct {
	limits        Limits
	nowNS         func() int64
	res           Response
	line          []byte
	lineOverflow  bool
	data          []byte
	hasData       bool
	eventOverflow bool
	eventErr      bool
	skipLF        bool
	sawFirstLine  bool
	protocolErr   string
}

// feedChunk carries unfinished SSE lines across reads and handles split CRLF pairs.
func (p *sseParser) feedChunk(chunk []byte) {
	for len(chunk) > 0 && !p.res.SawDone && p.protocolErr == "" {
		// A CR at the end of the previous read may have a matching LF here.
		if p.skipLF {
			p.skipLF = false
			if chunk[0] == '\n' {
				if p.res.ResponseBytes >= p.limits.MaxResponseBytes {
					p.res.ResponseBytes = p.limits.MaxResponseBytes + 1
					p.protocolErr = "response_too_large"
					return
				}
				p.res.ResponseBytes++
				chunk = chunk[1:]
				continue
			}
		}

		// Scan for either CR or LF so bare CR, CRLF (even split across buffer reads), and LF match identically.
		idx := bytes.IndexAny(chunk, "\r\n")
		if idx < 0 {
			if int64(len(chunk)) > p.limits.MaxResponseBytes-p.res.ResponseBytes {
				p.res.ResponseBytes = p.limits.MaxResponseBytes + 1
				p.protocolErr = "response_too_large"
				return
			}
			p.res.ResponseBytes += int64(len(chunk))
			p.appendLine(chunk)
			return
		}

		step := idx + 1
		if int64(step) > p.limits.MaxResponseBytes-p.res.ResponseBytes {
			p.res.ResponseBytes = p.limits.MaxResponseBytes + 1
			p.protocolErr = "response_too_large"
			return
		}
		p.res.ResponseBytes += int64(step)

		if idx > 0 {
			p.appendLine(chunk[:idx])
		}
		term := chunk[idx]
		chunk = chunk[idx+1:]
		p.finishLine()
		p.skipLF = term == '\r'
		if p.res.SawDone && p.skipLF && len(chunk) > 0 && chunk[0] == '\n' {
			p.skipLF = false
			if p.res.ResponseBytes >= p.limits.MaxResponseBytes {
				p.res.ResponseBytes = p.limits.MaxResponseBytes + 1
				p.protocolErr = "response_too_large"
				return
			}
			p.res.ResponseBytes++
			chunk = chunk[1:]
		}
	}
}

// appendLine bounds the current line before adding more bytes to the buffer.
func (p *sseParser) appendLine(s []byte) {
	if p.lineOverflow {
		return
	}

	remaining := p.limits.MaxSSELineBytes - int64(len(p.line))
	if int64(len(s)) > remaining {
		if remaining > 0 {
			p.line = append(p.line, s[:remaining]...)
		}
		p.lineOverflow = true
		return
	}

	p.line = append(p.line, s...)
}

// finishLine processes one SSE field or ends the event on a blank line.
func (p *sseParser) finishLine() {
	line := p.line
	if !p.sawFirstLine {
		line = bytes.TrimPrefix(line, []byte{0xef, 0xbb, 0xbf})
		p.sawFirstLine = true
	}

	defer func() {
		p.line = p.line[:0]
		p.lineOverflow = false
	}()

	// A truncated line must never be treated as an event boundary.
	if len(line) == 0 && !p.lineOverflow {
		p.finishEvent()
		return
	}

	if p.lineOverflow {
		p.protocolErr = "line_too_large"
		return
	}

	if line[0] == ':' {
		return
	}

	// Split at the first colon so the data can contain more colons.
	field, value, _ := bytes.Cut(line, []byte(":"))
	if len(value) > 0 && value[0] == ' ' {
		value = value[1:]
	}

	switch {
	case bytes.Equal(field, []byte("data")):
		if p.hasData && !p.eventOverflow {
			if int64(len(p.data)) < p.limits.MaxSSEEventBytes {
				p.data = append(p.data, '\n')
			} else {
				p.eventOverflow = true
			}
		}

		p.hasData = true
		if int64(len(value)) > p.limits.MaxSSEEventBytes-int64(len(p.data)) {
			p.eventOverflow = true
		} else if !p.eventOverflow {
			p.data = append(p.data, value...)
		}
	case bytes.Equal(field, []byte("event")) && bytes.Equal(value, []byte("error")):
		p.eventErr = true
	}
}

// finishEvent checks the assembled event before updating answer timing and usage.
func (p *sseParser) finishEvent() {
	// Check framing errors, terminal error events, and the [DONE] marker.
	defer func() {
		p.data = p.data[:0]
		p.hasData = false
		p.eventOverflow = false
		p.eventErr = false
	}()

	if !p.hasData && !p.eventErr {
		return
	}

	if p.eventOverflow {
		p.protocolErr = "event_too_large"
		return
	}

	if p.eventErr {
		p.res.SawTerminalError = true
		if p.res.ErrorCode == "" && len(p.data) > 0 {
			p.res.ErrorCode = extractErrorCode(p.data)
		}
		p.protocolErr = "terminal_error"
		return
	}

	trimmed := bytes.TrimSpace(p.data)
	if bytes.Equal(trimmed, []byte("[DONE]")) {
		p.res.SawDone = true
		return
	}

	// Decode event JSON and reject embedded error payloads.
	var event struct {
		Choices []struct {
			Index *int `json:"index"`
			Delta struct {
				Content *string `json:"content"`
			} `json:"delta"`
			FinishReason *string `json:"finish_reason"`
		} `json:"choices"`
		Usage   json.RawMessage `json:"usage"`
		Timings json.RawMessage `json:"timings"`
		Error   json.RawMessage `json:"error"`
	}

	if err := json.Unmarshal(trimmed, &event); err != nil {
		p.protocolErr = "invalid_json"
		return
	}

	if hasJSONError(event.Error) {
		p.res.SawTerminalError = true
		if p.res.ErrorCode == "" {
			p.res.ErrorCode = extractErrorCode(trimmed)
		}
		p.protocolErr = "terminal_error"
		return
	}

	// Enforce single-answer choice consistency and record content-event timing.
	if len(event.Choices) > 1 {
		p.protocolErr = "multiple_choices"
		return
	}

	eventHasText := false
	if len(event.Choices) == 1 {
		choice := event.Choices[0]
		if choice.Index != nil && *choice.Index != 0 {
			p.protocolErr = "invalid_choice_index"
			return
		}
		if choice.Delta.Content != nil && *choice.Delta.Content != "" {
			eventHasText = true
		}
		if choice.FinishReason != nil && *choice.FinishReason != "" {
			reason, ok := sanitizeFinishReason(*choice.FinishReason)
			if !ok {
				p.protocolErr = "invalid_finish_reason"
				return
			}
			if p.res.FinishReason != "" && p.res.FinishReason != reason {
				p.protocolErr = "conflicting_finish_reason"
				return
			}
			p.res.FinishReason = reason
		}
	}

	if eventHasText {
		at := p.nowNS()
		p.res.SawNonemptyText = true
		p.res.ContentEventCount++
		if p.res.FirstTextNS == nil {
			v := at
			p.res.FirstTextNS = &v
		} else if p.res.LastTextNS != nil {
			gap := at - *p.res.LastTextNS
			if gap >= 0 && (p.res.MaxContentGapNS == nil || gap > *p.res.MaxContentGapNS) {
				g := gap
				p.res.MaxContentGapNS = &g
			}
		}
		last := at
		p.res.LastTextNS = &last
	}

	// Capture billing usage and engine timings separately.
	if len(event.Usage) > 0 && !bytes.Equal(bytes.TrimSpace(event.Usage), []byte("null")) {
		if prompt, completion := parseUsage(event.Usage); prompt != nil || completion != nil {
			if prompt != nil {
				p.res.PromptTokens = prompt
			}
			if completion != nil {
				p.res.CompletionTokens = completion
			}
		}
	}

	if parsed := parseTimings(event.Timings); parsed != nil {
		p.res.Timings = mergeTimings(p.res.Timings, parsed)
	}
}

// sanitizeFinishReason restricts finish reasons to known safe protocol tokens.
func sanitizeFinishReason(reason string) (string, bool) {
	switch reason {
	case "stop", "length", "content_filter", "tool_calls", "function_call":
		return reason, true
	default:
		return "", false
	}
}

var errResponseTooLarge = errors.New("response exceeds max bytes")

// readBoundedAll distinguishes a full response from one cut short by the byte limit.
func readBoundedAll(r io.Reader, maxBytes int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if int64(len(data)) > maxBytes {
		return data[:maxBytes], errResponseTooLarge
	}

	return data, err
}

// classifyReadError separates cancellation and timeouts from other read failures.
func classifyReadError(ctx context.Context, res Response, err error) Response {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		res.ClientStatus = schema.ClientStatusTimeout
		res.TransportErrorKind = "deadline_exceeded"
		return res
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		res.ClientStatus = schema.ClientStatusCanceled
		res.TransportErrorKind = "canceled"
		return res
	}

	res.ClientStatus = schema.ClientStatusTransportError
	res.TransportErrorKind = "read_error"
	return res
}

// hasJSONError checks for a non-null error field in the backend response.
func hasJSONError(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

// parseUsage accepts only explicit non-negative usage token counts and never consults timings.
func parseUsage(raw json.RawMessage) (*int64, *int64) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}

	var usage struct {
		PromptTokens     *int64 `json:"prompt_tokens"`
		CompletionTokens *int64 `json:"completion_tokens"`
	}
	if err := json.Unmarshal(trimmed, &usage); err != nil {
		return nil, nil
	}

	var prompt, completion *int64
	if usage.PromptTokens != nil && *usage.PromptTokens >= 0 {
		v := *usage.PromptTokens
		prompt = &v
	}
	if usage.CompletionTokens != nil && *usage.CompletionTokens >= 0 {
		v := *usage.CompletionTokens
		completion = &v
	}

	return prompt, completion
}

// parseTimings captures engine timings separately from usage counts.
func parseTimings(raw json.RawMessage) *schema.Timings {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}

	var t schema.Timings
	if err := json.Unmarshal(trimmed, &t); err != nil {
		return nil
	}

	if t.PromptN == nil && t.CacheN == nil && t.PredictedN == nil &&
		t.PromptMS == nil && t.PredictedMS == nil && t.PredictedPerSecond == nil {
		return nil
	}

	return &t
}

// mergeTimings keeps earlier measurements when a later event omits them.
func mergeTimings(dst, src *schema.Timings) *schema.Timings {
	if dst == nil {
		return src
	}
	if src.PromptN != nil {
		dst.PromptN = src.PromptN
	}
	if src.CacheN != nil {
		dst.CacheN = src.CacheN
	}
	if src.PredictedN != nil {
		dst.PredictedN = src.PredictedN
	}
	if src.PromptMS != nil {
		dst.PromptMS = src.PromptMS
	}
	if src.PredictedMS != nil {
		dst.PredictedMS = src.PredictedMS
	}
	if src.PredictedPerSecond != nil {
		dst.PredictedPerSecond = src.PredictedPerSecond
	}

	return dst
}
