package quota

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/therealshek/llmgate/internal/trace"
)

// Counter uses the same backend chat parser and tokenizer as inference.
// Startup owns its transport; the caller supplies a bounded context for both calls.
type Counter struct {
	target    url.URL
	transport http.RoundTripper
	maxBytes  int64
}

// NewCounter uses an immutable copy of the upstream URL and a bounded response size.
func NewCounter(target *url.URL, transport http.RoundTripper, maxBytes int64) *Counter {
	counter := &Counter{transport: transport, maxBytes: maxBytes}
	if target != nil {
		counter.target = *target
	}

	return counter
}

// tokenID rejects null, which encoding/json silently accepts for integer fields.
type tokenID int32

// UnmarshalJSON accepts only nonnegative token IDs that fit in a signed 32-bit integer.
func (id *tokenID) UnmarshalJSON(data []byte) error {
	value, err := strconv.ParseUint(string(data), 10, 31)
	if err != nil {
		return ErrUnavailable
	}

	*id = tokenID(value)
	return nil
}

// Count renders the complete request, then tokenizes with inference's special-token options.
// This is verified for text chat on llama.cpp b11681, not arbitrary inference backends.
func (c *Counter) Count(ctx context.Context, body []byte) (int64, error) {
	var rendered struct {
		Prompt *string `json:"prompt"`
	}
	trace.Emit(ctx, trace.Event{Stage: "template"})
	if err := c.post(ctx, "apply-template", body, &rendered); err != nil {
		return 0, err
	}

	if rendered.Prompt == nil {
		return 0, fmt.Errorf("decode rendered prompt: %w", ErrUnavailable)
	}

	payload, err := json.Marshal(struct {
		Content      string `json:"content"`
		AddSpecial   bool   `json:"add_special"`
		ParseSpecial bool   `json:"parse_special"`
	}{Content: *rendered.Prompt, AddSpecial: true, ParseSpecial: true})
	if err != nil {
		return 0, fmt.Errorf("encode prompt: %w", ErrUnavailable)
	}

	var tokenized struct {
		Tokens []tokenID `json:"tokens"`
	}
	trace.Emit(ctx, trace.Event{Stage: "tokenize"})
	if err := c.post(ctx, "tokenize", payload, &tokenized); err != nil {
		return 0, err
	}

	if tokenized.Tokens == nil || (len(tokenized.Tokens) == 0 && *rendered.Prompt != "") {
		return 0, fmt.Errorf("decode prompt tokens: %w", ErrUnavailable)
	}

	return int64(len(tokenized.Tokens)), nil
}

// post sends a counting request under the caller’s deadline and bounds the reply.
func (c *Counter) post(ctx context.Context, path string, body []byte, result any) error {
	if c == nil || c.transport == nil || c.target.Host == "" || c.maxBytes <= 0 {
		return fmt.Errorf("configure prompt counter: %w", ErrUnavailable)
	}

	target := c.target.JoinPath(path)

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create prompt count request: %w", ErrUnavailable)
	}

	request.Header.Set("Content-Type", "application/json")

	// Both counting POSTs are read-only. A nil marker lets net/http replay
	// them on a stale pooled connection without sending a key upstream.
	request.Header["Idempotency-Key"] = nil

	response, err := c.transport.RoundTrip(request)
	if err != nil {
		return fmt.Errorf("count prompt tokens: %w: %w", ErrCountingBackendUnavailable, ErrUnavailable)
	}
	defer response.Body.Close()

	// Separate backend outages from rejected counting requests.
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		if response.StatusCode >= 500 && response.StatusCode < 600 {
			return fmt.Errorf("prompt count response HTTP %d: %w: %w", response.StatusCode, ErrCountingBackendUnavailable, ErrUnavailable)
		}

		if path == "apply-template" && response.StatusCode == http.StatusBadRequest {
			return fmt.Errorf("render chat request: %w", ErrInvalidRequest)
		}

		return fmt.Errorf("prompt count response: %w", ErrUnavailable)
	}

	// Read one extra byte to distinguish an exact fit from a truncated reply.
	data, err := io.ReadAll(io.LimitReader(response.Body, c.maxBytes+1))
	if err != nil {
		return fmt.Errorf("read prompt count response: %w: %w", ErrCountingBackendUnavailable, ErrUnavailable)
	}

	if int64(len(data)) > c.maxBytes {
		return fmt.Errorf("read prompt count response: %w", ErrUnavailable)
	}

	if err := json.Unmarshal(data, result); err != nil {
		return fmt.Errorf("decode prompt count response: %w", ErrUnavailable)
	}

	return nil
}
