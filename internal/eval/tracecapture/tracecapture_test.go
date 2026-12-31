package tracecapture

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
)

func TestSubscribeSanitizesSecretsAndTickets(t *testing.T) {
	const (
		traceToken = "super-secret-trace-token-0123456789"
		apiKey     = "sk-secret-api-key-9876543210"
		ticket     = "one-use-ticket-xyz"
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != TracePath {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+traceToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)

		events := []string{
			fmt.Sprintf(`{"stage":"ready","detail":%q,"us":0}`, ticket),
			fmt.Sprintf(`{"stage":%q,"us":5}`, ticket),
			`{"stage":"request","detail":"req-abc-123","us":10}`,
			fmt.Sprintf(`{"stage":"auth","detail":%q,"us":500}`, apiKey),
			fmt.Sprintf(`{"stage":"attempt","value":1,"us":600}`),
			fmt.Sprintf(`{"stage":"select","backend":"gpu","detail":%q,"us":800}`, ticket),
			`{"stage":"candidate","detail":"promptword","us":850}`,
			`{"stage":"result","detail":"promptword","value":200,"us":5000}`,
			`{"stage":"end","us":5200}`,
		}
		for _, ev := range events {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", ev)
			flusher.Flush()
		}
	}))
	defer srv.Close()

	baseURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}

	sess, errRec := Subscribe(context.Background(), srv.Client(), baseURL, traceToken, apiKey, "run-1", "req-0001")
	if sess == nil {
		t.Fatalf("expected active session, got error record: %+v", errRec)
	}
	if sess.Ticket != ticket {
		t.Fatalf("ticket = %q, want %q", sess.Ticket, ticket)
	}

	rec := sess.Wait()
	if rec.Status != StatusComplete || !rec.SawEnd {
		t.Fatalf("unexpected record status: %+v", rec)
	}
	if rec.RequestID != "req-abc-123" {
		t.Fatalf("request_id = %q, want req-abc-123", rec.RequestID)
	}
	for _, ev := range rec.Events {
		if ev.Stage == "ready" || ev.Stage == ticket || ev.Stage == "candidate" {
			t.Fatalf("disallowed stage persisted: %+v", rec.Events)
		}
	}

	path := filepath.Join(t.TempDir(), "traces.jsonl")
	sink, err := NewSink(path)
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	sink.Record(rec)
	if err := sink.Finish(path); err != nil {
		t.Fatalf("Finish: %v", err)
	}

	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(loaded) != 1 || loaded[0].ID != "req-0001" || len(loaded[0].Events) != len(rec.Events) {
		t.Fatalf("loaded mismatch: %+v", loaded)
	}
}

func TestSubscribeIncompleteWhenMissingEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: {\"stage\":\"ready\",\"detail\":\"t1\",\"us\":0}\n\n")
		_, _ = fmt.Fprintf(w, "data: {\"stage\":\"wait\",\"value\":1,\"us\":100}\n\n")
	}))
	defer srv.Close()

	baseURL, _ := url.Parse(srv.URL)
	sess, _ := Subscribe(context.Background(), srv.Client(), baseURL, "tok", "", "run-1", "req-1")
	if sess == nil {
		t.Fatal("expected session")
	}

	rec := sess.Wait()
	if rec.Status != StatusIncomplete || rec.SawEnd || rec.ErrorKind != "missing_end" {
		t.Fatalf("expected incomplete/missing_end, got %+v", rec)
	}
}

func TestSubscribeIncompleteWhenEndFrameUnterminated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: {\"stage\":\"ready\",\"detail\":\"t1\",\"us\":0}\n\n")
		_, _ = fmt.Fprintf(w, "data: {\"stage\":\"end\",\"us\":100}\n")
	}))
	defer srv.Close()

	baseURL, _ := url.Parse(srv.URL)
	sess, _ := Subscribe(context.Background(), srv.Client(), baseURL, "tok", "", "run-1", "req-1")
	if sess == nil {
		t.Fatal("expected session")
	}

	rec := sess.Wait()
	if rec.Status != StatusIncomplete || rec.SawEnd || rec.ErrorKind != "missing_end" {
		t.Fatalf("expected incomplete/missing_end for unterminated end frame, got %+v", rec)
	}
}

func TestSubscribeRejectsEmptyDataFrame(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: {\"stage\":\"ready\",\"detail\":\"t1\",\"us\":0}\n\n")
		_, _ = fmt.Fprintf(w, "data:\n\n")
		_, _ = fmt.Fprintf(w, "data: {\"stage\":\"end\",\"us\":100}\n\n")
	}))
	defer srv.Close()

	baseURL, _ := url.Parse(srv.URL)
	sess, _ := Subscribe(context.Background(), srv.Client(), baseURL, "tok", "", "run-1", "req-1")
	if sess == nil {
		t.Fatal("expected session")
	}

	rec := sess.Wait()
	if rec.Status != StatusIncomplete || rec.ErrorKind != "invalid_json" {
		t.Fatalf("expected incomplete/invalid_json for empty data frame, got %+v", rec)
	}
}

func TestSubscribeUnavailableOnNon200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "full", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	baseURL, _ := url.Parse(srv.URL)
	sess, rec := Subscribe(context.Background(), srv.Client(), baseURL, "tok", "", "run-1", "req-1")
	if sess != nil {
		t.Fatal("expected nil session on 503")
	}
	if rec.Status != StatusUnavailable || rec.ErrorKind != "http_503" {
		t.Fatalf("unexpected unavailable record: %+v", rec)
	}
}

func TestLoadEmptyFileReturnsNonNilSlice(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.jsonl")
	sink, err := NewSink(path)
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	if err := sink.Finish(path); err != nil {
		t.Fatalf("Finish: %v", err)
	}

	records, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if records == nil || len(records) != 0 {
		t.Fatalf("expected non-nil empty slice, got %#v", records)
	}
}
