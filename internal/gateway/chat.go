package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/therealshek/llmgate/internal/api"
	"github.com/therealshek/llmgate/internal/queue"
	"github.com/therealshek/llmgate/internal/quota"
	"github.com/therealshek/llmgate/internal/router"
)

// chatHandler validates chat completion requests and forwards valid payloads
// to the configured streaming or non-streaming backend handler.
type chatHandler struct {
	prefixAffinity     bool
	backends           map[string]Backend
	routing            *router.Router
	maxBodyBytes       int64
	maxTokens          int64
	maxAttempts        int
	streamErrorTimeout time.Duration
}

// ServeHTTP validates one client payload before passing it to the attempt loop.
func (h *chatHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The OpenAI chat completions API requires JSON payloads.
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeChatError(
			w,
			http.StatusUnsupportedMediaType,
			"Content-Type must be application/json",
			"unsupported_media_type",
		)

		return
	}

	// Cap the bytes read from the client to prevent unbounded memory growth.
	limited := http.MaxBytesReader(w, r.Body, h.maxBodyBytes)
	defer limited.Close()

	body, err := io.ReadAll(limited)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeChatError(
				w,
				http.StatusRequestEntityTooLarge,
				"request body exceeds the size limit",
				"body_too_large",
			)
		} else {
			writeChatError(w, http.StatusBadRequest, "could not read request body", "invalid_body")
		}

		return
	}

	// Check whether the client requested streaming or a single JSON response.
	options, err := parseChatRequest(body)
	if err != nil {
		writeChatError(
			w,
			http.StatusBadRequest,
			"request must be a JSON object with a boolean stream field when present",
			"invalid_json",
		)

		return
	}

	// Validate the client's token count, or add the configured default when omitted,
	// before the buffered request reaches the proxy.
	body, err = limitChatTokens(body, options.fields, h.maxTokens)
	if err != nil {
		writeChatError(
			w,
			http.StatusBadRequest,
			"max_tokens must be a positive integer within the configured limit",
			"invalid_max_tokens",
		)

		return
	}

	h.forward(w, r, body, options)
}

type chatRequest struct {
	fields map[string]json.RawMessage
	stream bool
}

const (
	routingPrefixBytes      = 512
	maxPredictionModelBytes = 256
	maxPrefixScanBytes      = 64 << 10
	prefixTimeout           = 5 * time.Millisecond
)

// chatPrefix reads one text user message after an optional system message.
// Decode only the bounded opening. Later turns must not change placement.
func chatPrefix(fields map[string]json.RawMessage, keyID int64, deadline time.Time) *router.Prefix {
	messages := fields["messages"]
	if len(messages) < routingPrefixBytes || !time.Now().Before(deadline) {
		return nil
	}

	decoder := json.NewDecoder(bytes.NewReader(messages[:min(len(messages), maxPrefixScanBytes)]))
	if token, err := decoder.Token(); err != nil || token != json.Delim('[') {
		return nil
	}

	type message struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}

	var first message
	if err := decoder.Decode(&first); err != nil {
		return nil
	}

	// Include system context without letting a shared template fill the user budget.
	var system string
	hasSystem := first.Role == "system"
	if hasSystem {
		if !time.Now().Before(deadline) {
			return nil
		}

		system = first.Content
		first = message{}
		if err := decoder.Decode(&first); err != nil {
			return nil
		}
	}

	if first.Role != "user" || len(first.Content) < routingPrefixBytes {
		return nil
	}

	digest := sha256.Sum256([]byte(system + first.Content[:routingPrefixBytes]))
	if !time.Now().Before(deadline) {
		return nil
	}

	prefix := &router.Prefix{Digest: digest}
	model := fields["model"]
	if keyID <= 0 || len(model) < 3 || len(model) > maxPredictionModelBytes || model[0] != '"' {
		return prefix
	}

	// Only predict for the backend's fixed chat template. Unknown options
	// (including tools and template overrides) can change the rendered prompt.
	for name := range fields {
		switch name {
		case "messages", "model", "max_tokens", "temperature", "stream", "stream_options", "top_p", "seed":
		default:
			return prefix
		}
	}

	scope := make([]byte, 8, 8+5+sha256.Size+len(model))
	binary.BigEndian.PutUint64(scope, uint64(keyID))
	modelScope := sha256.Sum256(append(scope, model...))
	scope = strconv.AppendBool(scope, hasSystem)
	scope = append(scope, digest[:]...)
	reuseKey := sha256.Sum256(append(scope, model...))
	prefix.ReuseKey = &reuseKey

	// The bounded decoder knows the full text size only for a single user turn.
	if len(messages) <= maxPrefixScanBytes && !decoder.More() {
		prefix.Prompt = router.Prompt{
			Scope: modelScope,
			Bytes: len(system) + len(first.Content),
		}
	}

	return prefix
}

// parseChatRequest unmarshals only top-level keys so validation can inspect options
// without rebuilding the client's model payload or dropping backend-specific fields.
func parseChatRequest(body []byte) (chatRequest, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return chatRequest{}, err
	}

	if fields == nil {
		return chatRequest{}, errors.New("request is not a JSON object")
	}

	var stream bool

	if raw, exists := fields["stream"]; exists {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return chatRequest{}, errors.New("stream is not a boolean")
		}

		if err := json.Unmarshal(raw, &stream); err != nil {
			return chatRequest{}, err
		}
	}

	return chatRequest{fields: fields, stream: stream}, nil
}

// limitChatTokens preserves a valid explicit cap and supplies the default when absent.
func limitChatTokens(body []byte, fields map[string]json.RawMessage, limit int64) ([]byte, error) {
	if limit == 0 {
		return body, nil
	}

	raw, exists := fields["max_tokens"]
	if !exists {
		return addDefaultChatTokens(body, len(fields), limit), nil
	}

	var tokens int64
	if err := json.Unmarshal(raw, &tokens); err != nil {
		return nil, err
	}

	if tokens <= 0 || tokens > limit {
		return nil, errors.New("max_tokens is outside the configured limit")
	}

	return body, nil
}

// addDefaultChatTokens inserts one field into an already validated JSON object.
// Keep the client's existing bytes instead of re-encoding unknown backend fields.
func addDefaultChatTokens(body []byte, fieldCount int, limit int64) []byte {
	closingBrace := len(bytes.TrimRight(body, " \t\r\n")) - 1
	tokenField := strconv.AppendInt([]byte(`"max_tokens":`), limit, 10)
	result := make([]byte, 0, len(body)+len(tokenField)+1)

	result = append(result, body[:closingBrace]...)
	if fieldCount > 0 {
		result = append(result, ',')
	}

	result = append(result, tokenField...)
	result = append(result, body[closingBrace:]...)

	return result
}

// writeChatError writes an invalid_request_error in OpenAI JSON format.
func writeChatError(w http.ResponseWriter, status int, message, code string) {
	_ = api.WriteError(w, status, api.Error{
		Message: message,
		Type:    "invalid_request_error",
		Code:    code,
	})
}

// writeQuotaError exposes a retry delay only for an exhausted daily budget.
func writeQuotaError(w http.ResponseWriter, err error) {
	w.Header().Set("Cache-Control", "no-store")

	if exhausted, ok := errors.AsType[*quota.Exhausted](err); ok {
		seconds := int64(exhausted.RetryAfter / time.Second)
		if exhausted.RetryAfter%time.Second != 0 {
			seconds++
		}

		w.Header().Set("Retry-After", strconv.FormatInt(max(1, seconds), 10))
		_ = api.WriteError(w, http.StatusTooManyRequests, api.Error{
			Message: "daily token quota exhausted",
			Type:    "rate_limit_error",
			Code:    "token_quota_exceeded",
		})

		return
	}

	if errors.Is(err, quota.ErrInvalidRequest) {
		writeChatError(w, http.StatusBadRequest, "quota accounting requires supported text chat and one completion with positive token limits", "invalid_quota_request")
		return
	}

	_ = api.WriteError(w, http.StatusServiceUnavailable, api.Error{
		Message: "token quota unavailable",
		Type:    "server_error",
		Code:    "token_quota_unavailable",
	})
}

// writeAdmissionError maps queue and routing failures to public API errors.
func writeAdmissionError(w http.ResponseWriter, err error) {
	w.Header().Set("Cache-Control", "no-store")

	status := http.StatusServiceUnavailable
	response := api.Error{
		Message: "inference admission unavailable",
		Type:    "server_error",
		Code:    "admission_unavailable",
	}

	switch {
	case errors.Is(err, router.ErrNoBackend), errors.Is(err, router.ErrBackendUnavailable):
		response = api.Error{Message: "no healthy backend available", Type: "server_error", Code: "no_backend"}
	case errors.Is(err, queue.ErrFull):
		status = http.StatusTooManyRequests
		response = api.Error{Message: "inference queue is full", Type: "rate_limit_error", Code: "queue_full"}

		w.Header().Set("Retry-After", "1")
	case errors.Is(err, queue.ErrTimeout):
		response = api.Error{Message: "inference queue wait expired", Type: "server_error", Code: "queue_timeout"}
	}

	_ = api.WriteError(w, status, response)
}
