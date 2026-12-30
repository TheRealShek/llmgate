package trace

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/therealshek/llmgate/internal/requestlog"
)

// TestSubscription verifies isolation across simultaneous viewers and one-use redemption.
func TestSubscription(t *testing.T) {
	const token = "test-trace-token"
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(ticketHeader) != "" || r.Header.Get("Authorization") != "Bearer chat-secret" {
			t.Error("wrong downstream headers")
		}
		r.Pattern = "POST /v1/chat/completions"
		Emit(r.Context(), Event{Stage: "slot", Backend: "cpu"})
		w.WriteHeader(http.StatusNoContent)
	})
	traced := Wrap(next, token)
	checkPattern := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traced.ServeHTTP(w, r)
		if r.Method == "POST" && r.Pattern != "POST /v1/chat/completions" {
			t.Error("missing matched chat route")
		}
	})
	server := httptest.NewServer(requestlog.NewHandler(checkPattern, slog.New(slog.DiscardHandler)))
	defer server.Close()

	client := server.Client()
	client.Timeout = 3 * time.Second
	do := func(method, path, auth, ticket string, status int) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+auth)
		req.Header.Set(ticketHeader, ticket)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != status {
			res.Body.Close()
			t.Fatalf("got %d, want %d", res.StatusCode, status)
		}
		return res
	}

	do("GET", "/v1/trace", "bad", "", 401).Body.Close()
	var readers [2]*bufio.Reader
	var tickets [2]string
	for i := range readers {
		res := do("GET", "/v1/trace", token, "", 200)
		defer res.Body.Close()
		readers[i] = bufio.NewReader(res.Body)
		line, err := readers[i].ReadString('\n')
		var ready Event
		if err != nil || json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ready) != nil ||
			ready.Stage != "ready" || ready.Detail == "" {
			t.Fatal("missing ticket")
		}
		tickets[i] = ready.Detail
	}

	for i := 1; i >= 0; i-- {
		res := do("POST", "/v1/chat/completions", "chat-secret", tickets[i], 204)
		res.Body.Close()
		events, err := io.ReadAll(readers[i])
		id := res.Header.Get("X-Request-ID")
		if err != nil || id == "" ||
			!strings.Contains(string(events), id) ||
			!strings.Contains(string(events), `"stage":"slot"`) ||
			!strings.Contains(string(events), `"stage":"end"`) {
			t.Fatal("incomplete or crossed trace")
		}
		for _, secret := range []string{token, "chat-secret", tickets[i]} {
			if strings.Contains(string(events), secret) {
				t.Fatal("leaked credential")
			}
		}
		do("POST", "/v1/chat/completions", "chat-secret", tickets[i], 409).Body.Close()
	}
}

func TestSlowSubscriber(t *testing.T) {
	s := &stream{events: make(chan Event, 1)}
	ctx := context.WithValue(t.Context(), contextKey{}, s)
	Emit(ctx, Event{Stage: "first"})
	Emit(ctx, Event{Stage: "second"})
	if !s.overflow || len(s.events) != 1 || (<-s.events).Stage != "first" {
		t.Fatal("expected a bounded prefix")
	}
}
