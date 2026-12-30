package usage

import (
	"bytes"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"
)

// responseWriter observes only bytes accepted by the client-facing writer.
// It never delays forwarding until a whole SSE event or JSON body has arrived.
type responseWriter struct {
	http.ResponseWriter
	observer       *observer
	status         int
	deliveryFailed atomic.Bool
}

// Unwrap exposes the original writer to response controllers.
func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// WriteHeader remembers the first non-informational status for accounting.
func (w *responseWriter) WriteHeader(status int) {
	if status >= 200 && w.status == 0 {
		w.status = status
	}

	w.ResponseWriter.WriteHeader(status)
}

// Write feeds only bytes accepted by the downstream writer to the observer.
func (w *responseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}

	n, err := w.ResponseWriter.Write(p)
	if n > 0 {
		w.observer.feed(p[:n], time.Now())
	}

	if err != nil {
		w.deliveryFailed.Store(true)
	}

	return n, err
}

// FlushError forwards the reverse proxy's flush to the underlying client writer.
// Proxy header flushes may run concurrently with body writes.
func (w *responseWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err != nil {
		w.deliveryFailed.Store(true)
	}

	return err
}

// Flush preserves streaming delivery through the accounting wrapper.
func (w *responseWriter) Flush() { _ = w.FlushError() }

type observer struct {
	streaming  bool
	maxBytes   int
	body       []byte
	overflow   bool
	line       []byte
	lineFull   bool
	data       []byte
	hasData    bool
	eventFull  bool
	eventErr   bool
	skipLF     bool
	firstLine  bool
	done       bool
	failed     bool
	malformed  bool
	chunks     int64
	firstData  *time.Time
	first      func(time.Time)
	prompt     *int64
	completion *int64
}

// feed buffers bounded JSON or assembles SSE lines across arbitrary writes.
func (o *observer) feed(p []byte, at time.Time) {
	// Discard oversized JSON metadata without interrupting the reply.
	if !o.streaming {
		if o.overflow {
			return
		}

		if len(p) > o.maxBytes-len(o.body) {
			o.body = nil
			o.overflow = true

			return
		}

		o.body = append(o.body, p...)

		return
	}

	// Even the smallest metadata budget must fit a BOM and a terminal SSE field.
	limit := max(o.maxBytes, len("\xef\xbb\xbfdata: [DONE]"))
	for _, char := range p {
		if o.skipLF {
			o.skipLF = false

			if char == '\n' {
				continue
			}
		}

		if char == '\r' || char == '\n' {
			o.finishLine(at, limit)
			o.skipLF = char == '\r'

			continue
		}

		if len(o.line) < limit {
			o.line = append(o.line, char)
		} else {
			o.lineFull = true
		}
	}
}

// finishLine consumes one SSE field or dispatches the event at a blank line.
func (o *observer) finishLine(at time.Time, limit int) {
	line := o.line
	if o.firstLine {
		line = bytes.TrimPrefix(line, []byte{0xef, 0xbb, 0xbf})
		o.firstLine = false
	}

	defer func() { o.line = o.line[:0]; o.lineFull = false }()

	// A truncated line must never be mistaken for an event boundary.
	if len(line) == 0 && !o.lineFull {
		o.finishEvent(at)
		return
	}

	field, value, hasColon := bytes.Cut(line, []byte(":"))
	if o.lineFull && !hasColon {
		return
	}

	if len(value) > 0 && value[0] == ' ' {
		value = value[1:]
	}

	switch string(field) {
	case "event":
		o.eventErr = !o.lineFull && bytes.Equal(value, []byte("error"))
	case "data":
		// Joined data fields include one newline between values.
		remaining := limit - len(o.data)
		if o.hasData {
			remaining--
		}

		if o.eventFull || o.lineFull || len(value) > remaining {
			o.hasData, o.eventFull = true, true
			return
		}

		if o.hasData {
			o.data = append(o.data, '\n')
		}

		o.data = append(o.data, value...)
		o.hasData = true
	}
}

// finishEvent distinguishes terminal markers from timed data events.
func (o *observer) finishEvent(at time.Time) {
	defer func() {
		o.data = o.data[:0]
		o.hasData, o.eventFull, o.eventErr = false, false, false
	}()

	if !o.hasData || o.done {
		return
	}

	if !o.eventFull && bytes.Equal(bytes.TrimSpace(o.data), []byte("[DONE]")) {
		o.done = true
		return
	}

	o.chunks++
	if o.firstData == nil {
		o.firstData = &at
		if o.first != nil {
			o.first(at)
		}
	}

	if o.eventErr {
		o.failed = true
	}

	if !o.eventFull && len(o.data) <= o.maxBytes {
		o.inspectJSON(o.data)
	} else {
		o.prompt, o.completion = nil, nil
	}
}

// inspectJSON extracts backend errors and usage without retaining response text.
func (o *observer) inspectJSON(body []byte) {
	var response *struct {
		Usage json.RawMessage `json:"usage"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(body, &response); err != nil || response == nil {
		// SSE data fields may contain plain text. A JSON completion must be an object.
		if !o.streaming {
			o.malformed = true
		}

		o.prompt, o.completion = nil, nil
		return
	}

	if len(response.Error) != 0 && !bytes.Equal(bytes.TrimSpace(response.Error), []byte("null")) {
		o.failed = true
	}

	if len(response.Usage) == 0 {
		return
	}

	var counts struct {
		Prompt     *int64 `json:"prompt_tokens"`
		Completion *int64 `json:"completion_tokens"`
	}

	o.prompt, o.completion = nil, nil

	if err := json.Unmarshal(response.Usage, &counts); err != nil || counts.Prompt == nil ||
		counts.Completion == nil || *counts.Prompt < 0 || *counts.Completion < 0 {
		return
	}

	o.prompt, o.completion = counts.Prompt, counts.Completion
}
