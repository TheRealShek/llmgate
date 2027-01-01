// Package trace streams bounded, request-local decisions to the development visualizer.
package trace

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/therealshek/llmgate/internal/api"
	"github.com/therealshek/llmgate/internal/requestlog"
)

const (
	maxStreams     = 16
	bufferSize     = 128
	streamLifetime = 5 * time.Minute
	ticketHeader   = "X-Trace-Ticket"
)

// Event carries only gateway decisions. Never include client data, credentials or error text.
type Event struct {
	Prediction string `json:"prediction,omitempty"`
	Stage      string `json:"stage"`
	Backend    string `json:"backend,omitempty"`
	Detail     string `json:"detail,omitempty"`
	Value      int64  `json:"value"`
	Extra      int64  `json:"extra,omitempty"`
	Micros     int64  `json:"us"`
}

type contextKey struct{}

type stream struct {
	events   chan Event
	overflow bool
}

// Enabled lets callers skip work used only by a live trace.
func Enabled(ctx context.Context) bool {
	s, _ := ctx.Value(contextKey{}).(*stream)
	return s != nil && !s.overflow
}

// Emit runs on the request goroutine only. A slow viewer must never delay inference.
func Emit(ctx context.Context, event Event) {
	s, _ := ctx.Value(contextKey{}).(*stream)
	if s == nil || s.overflow {
		return
	}

	event.Micros = time.Since(requestlog.Started(ctx)).Microseconds()
	select {
	case s.events <- event:
	default:
		s.overflow = true
	}
}

type handler struct {
	next    http.Handler
	token   string
	slots   chan struct{}
	mu      sync.Mutex
	pending map[string]*stream
}

// Wrap installs the optional subscription endpoint after request identity is assigned.
func Wrap(next http.Handler, token string) http.Handler {
	if token == "" {
		return next
	}

	return &handler{
		next:    next,
		token:   token,
		slots:   make(chan struct{}, maxStreams),
		pending: make(map[string]*stream),
	}
}

// ServeHTTP redeems a ticket once, before passing the original writer to chat.
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/trace" && r.Method == http.MethodGet {
		r.Pattern = "GET /v1/trace"
		h.subscribe(w, r)
		return
	}

	// Bind before authentication so the viewer can observe a rejected key. A ticket
	// authorizes observation only. The normal chat handler still verifies the caller.
	ticket := r.Header.Get(ticketHeader)
	r.Header.Del(ticketHeader)
	if ticket != "" && r.Method == http.MethodPost && r.URL.Path == "/v1/chat/completions" {
		// Preserve the matched route on the outer logger’s request before cloning.
		r.Pattern = "POST /v1/chat/completions"
		h.mu.Lock()
		s := h.pending[ticket]
		delete(h.pending, ticket)
		h.mu.Unlock()
		if s == nil {
			_ = api.WriteError(w, http.StatusConflict, api.Error{
				Message: "trace ticket unavailable",
				Code:    "invalid_ticket",
				Type:    "invalid_request_error",
			})
			return
		}

		defer close(s.events)
		r = r.WithContext(context.WithValue(r.Context(), contextKey{}, s))
		Emit(r.Context(), Event{Stage: "request", Detail: requestlog.ID(r.Context())})
	}

	h.next.ServeHTTP(w, r)
}

// subscribe owns network I/O and removes unclaimed tickets on disconnect or expiry.
func (h *handler) subscribe(w http.ResponseWriter, r *http.Request) {
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+h.token)) != 1 {
		_ = api.WriteError(w, http.StatusUnauthorized, api.Error{
			Message: "invalid trace token",
			Code:    "invalid_token",
			Type:    "authentication_error",
		})
		return
	}

	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		_ = api.WriteError(w, http.StatusServiceUnavailable, api.Error{
			Message: "trace capacity reached",
			Code:    "trace_full",
			Type:    "server_error",
		})
		return
	}

	// Register before flushing the one-use ticket to the browser.
	ticket := rand.Text()
	s := &stream{events: make(chan Event, bufferSize)}
	h.mu.Lock()
	h.pending[ticket] = s
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.pending, ticket)
		h.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	if !send(w, Event{Stage: "ready", Detail: ticket}) {
		return
	}

	// Drain the bounded buffer even when chat finishes before the next read.
	timer := time.NewTimer(streamLifetime)
	defer timer.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
			return
		case e, ok := <-s.events:
			if !ok {
				// The channel close publishes the request goroutine’s final overflow flag.
				if !s.overflow {
					send(w, Event{Stage: "end"})
				}
				return
			}
			if !send(w, e) {
				return
			}
		}
	}
}

// send gives each network write its own deadline.
func send(w http.ResponseWriter, event Event) bool {
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return false
	}
	defer func() { _ = controller.SetWriteDeadline(time.Time{}) }()

	body, err := json.Marshal(event)
	if err != nil {
		return false
	}
	_, err = fmt.Fprintf(w, "data: %s\n\n", body)
	return err == nil && controller.Flush() == nil
}
