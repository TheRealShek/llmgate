package proxy

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/therealshek/llmgate/internal/api"
	"github.com/therealshek/llmgate/internal/requestlog"
)

// newForwarder keeps gateway credentials and retry decisions on the client side of the proxy.
func newForwarder(target *url.URL, transport http.RoundTripper) *httputil.ReverseProxy {
	// Copy the URL value so caller mutations do not change backend.
	backend := *target

	// ReverseProxy rewrites the request, sends it over transport with RoundTrip,
	// and copies the response back to the client.
	return &httputil.ReverseProxy{
		// Rewrite points the outbound URL to the backend and replaces caller identity
		// with the gateway ID while preserving the path and query. Gateway credentials stop here.
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(&backend)

			// Strip the client's gateway API key so credentials are never forwarded
			// or leaked into upstream inference backend logs.
			r.Out.Header.Del("Authorization")
			r.Out.Header.Del("X-Trace-Ticket")

			// Chat accounting and terminal SSE writes share the uncompressed response.
			if _, captured := r.In.Context().Value(attemptKey{}).(*Attempt); captured {
				r.Out.Header.Set("Accept-Encoding", "identity")
			}

			if id := requestlog.ID(r.In.Context()); id != "" {
				r.Out.Header.Set("X-Request-ID", id)
			}
		},
		ModifyResponse: func(response *http.Response) error {
			if requestlog.ID(response.Request.Context()) != "" {
				// The logging wrapper already set the client ID. ReverseProxy adds
				// backend headers, so remove its ID to avoid a duplicate or spoofed value.
				response.Header.Del("X-Request-ID")
			}

			if attempt, captured := response.Request.Context().Value(attemptKey{}).(*Attempt); captured {
				attempt.upstreamStatus = response.StatusCode

				response.Body = &attemptBody{ReadCloser: response.Body, attempt: attempt}
				if attempt.retryResponses {
					switch response.StatusCode {
					case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
						return &responseStatusError{status: response.StatusCode}
					}
				}

				if response.StatusCode < 200 || response.StatusCode >= 300 {
					return nil
				}

				for _, encoding := range response.Header.Values("Content-Encoding") {
					if !strings.EqualFold(encoding, "identity") {
						return errResponseEncoding
					}
				}
			}

			return nil
		},
		Transport:    transport,
		ErrorLog:     log.New(proxyLogWriter{logger: slog.Default()}, "", 0),
		ErrorHandler: handleUpstreamError,
	}
}

// handleUpstreamError maps transport and context failures into OpenAI-compatible HTTP error responses.
func handleUpstreamError(w http.ResponseWriter, r *http.Request, err error) {
	// Find the attempt that can still choose another backend.
	attempt, captured := r.Context().Value(attemptKey{}).(*Attempt)
	if errors.Is(err, context.Canceled) && !captured {
		return // Client disconnected early. Nothing to deliver.
	}

	status := http.StatusBadGateway

	if errors.Is(err, context.DeadlineExceeded) {
		status = http.StatusGatewayTimeout
	} else if networkErr, ok := errors.AsType[net.Error](err); ok && networkErr.Timeout() {
		status = http.StatusGatewayTimeout
	}

	if responseError, ok := errors.AsType[*responseStatusError](err); ok {
		status = responseError.status
	}

	// Save the outcome before deciding whether to send an error to the client.
	if captured {
		canceled := errors.Is(err, context.Canceled)
		attempt.retryable = !canceled && !errors.Is(err, errResponseEncoding)
		if canceled {
			status = http.StatusServiceUnavailable
		}

		attempt.status = status
	}

	// Transport errors can contain raw URLs or credentials. Log only the status.
	requestlog.Logger(r.Context()).WarnContext(r.Context(), "upstream request failed", "status", status)

	if captured {
		return
	}

	_ = api.WriteError(w, status, api.Error{
		Message: "upstream request failed",
		Type:    "server_error",
		Code:    "upstream_error",
	})
}

type proxyLogWriter struct {
	logger *slog.Logger
}

// Write intercepts ReverseProxy internal error logs to drop raw messages that may
// contain internal URLs or tokens.
func (w proxyLogWriter) Write(p []byte) (int, error) {
	w.logger.Warn("upstream response failed")
	return len(p), nil
}
