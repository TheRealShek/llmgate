package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/therealshek/llmgate/internal/eval/evidence"
	"github.com/therealshek/llmgate/internal/eval/schema"
)

func testSHA(ch string) string { return strings.Repeat(ch, 64) }

func makeStreamPayload() json.RawMessage {
	return json.RawMessage(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
}

func makeJSONPayload() json.RawMessage {
	return json.RawMessage(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
}

func writeSSEOK(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Request-ID", "req-test-1")
	_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n")
	_, _ = fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1}}\n\n")
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
}

func TestDialWithFallback(t *testing.T) {
	t.Run("falls back to next resolved address", func(t *testing.T) {
		var tried []string
		wantConn, peer := net.Pipe()
		defer func() {
			_ = wantConn.Close()
			_ = peer.Close()
		}()

		conn, err := dialWithFallback(
			context.Background(),
			func(_ context.Context, _ string, addr string) (net.Conn, error) {
				tried = append(tried, addr)
				if addr == "10.0.0.1:8080" {
					return nil, errors.New("connection refused")
				}
				return wantConn, nil
			},
			"tcp",
			[]string{"10.0.0.1:8080", "10.0.0.2:8080"},
		)
		if err != nil {
			t.Fatalf("expected fallback success, got %v", err)
		}
		if conn != wantConn {
			t.Fatalf("unexpected conn returned")
		}
		if len(tried) != 2 || tried[0] != "10.0.0.1:8080" || tried[1] != "10.0.0.2:8080" {
			t.Fatalf("unexpected dial sequence: %v", tried)
		}
	})

	t.Run("stops immediately when context is canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		var tried int
		_, err := dialWithFallback(
			ctx,
			func(_ context.Context, _ string, _ string) (net.Conn, error) {
				tried++
				return nil, errors.New("should not dial")
			},
			"tcp",
			[]string{"10.0.0.1:8080", "10.0.0.2:8080"},
		)
		if !errors.Is(err, context.Canceled) || tried != 0 {
			t.Fatalf("expected immediate context.Canceled with 0 dials, got err=%v tried=%d", err, tried)
		}
	})
}

func TestWarmupTimeoutConfigAndEnforcement(t *testing.T) {
	badCfg := RunConfig{TargetURL: "http://127.0.0.1:8080", MaxWorkers: 1, WarmupTimeout: -time.Second}
	if _, err := badCfg.NormalizeAndValidate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for negative WarmupTimeout, got %v", err)
	}

	defaultCfg := RunConfig{TargetURL: "http://127.0.0.1:8080", MaxWorkers: 1}
	if _, err := defaultCfg.NormalizeAndValidate(); err != nil {
		t.Fatalf("NormalizeAndValidate: %v", err)
	}
	if defaultCfg.WarmupTimeout != DefaultWarmupTimeout {
		t.Fatalf("WarmupTimeout=%v, want %v", defaultCfg.WarmupTimeout, DefaultWarmupTimeout)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "warmup-timeout",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     50,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers:            map[string]schema.CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Warmup:             []schema.WarmupRequest{{ID: "w1", Caller: "dev", Payload: makeJSONPayload()}},
		Requests:           []schema.ScheduledRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()}},
	}

	_, err := Run(context.Background(), sched, testSHA("7"), RunConfig{
		TargetURL:     srv.URL,
		MaxWorkers:    1,
		WarmupTimeout: 40 * time.Millisecond,
	})
	if !errors.Is(err, ErrWarmupFailed) || !strings.Contains(err.Error(), "deadline_exceeded") {
		t.Fatalf("expected warmup deadline_exceeded error, got %v", err)
	}
}

// TestCallerCredentials checks that even a different caller's key cannot enter result metadata.
func TestCallerCredentials(t *testing.T) {
	cfg := RunConfig{CallerKeys: map[string]string{"dev": "dev-key", "assistant": "assistant-key"}}
	key, secrets := cfg.credentials("dev")
	if key != "dev-key" || sanitizeRequestID("echo-assistant-key", secrets...) != "" {
		t.Fatal("caller key selection or cross-caller redaction failed")
	}
}

func TestRunRedactsEchoedAPIKeyMetadata(t *testing.T) {
	const secretKey = "lg_echo_secret_12345"
	var count atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", secretKey)
		w.Header().Set("Retry-After", secretKey)
		w.Header().Set("Content-Type", "application/json")
		if count.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = fmt.Fprintf(w, `{"error":{"code":"%s","message":"nope"}}`, secretKey)
			return
		}
		_, _ = fmt.Fprintf(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"%s"}]}`, secretKey)
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "echo",
		Split:              "fixture",
		MeasuredWindowMS:   100,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 100}},
		Callers:            map[string]schema.CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Requests: []schema.ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()},
			{ID: "r2", Caller: "dev", IntervalID: "i1", ArrivalMS: 10, Payload: makeJSONPayload()},
		},
	}

	outDir := t.TempDir()
	_, err := Run(context.Background(), sched, testSHA("e"), RunConfig{
		TargetURL:  srv.URL,
		APIKey:     secretKey,
		MaxWorkers: 1,
		OutputDir:  outDir,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	rows, _, err := schema.LoadResults(filepath.Join(outDir, "results.jsonl"))
	if err != nil {
		t.Fatalf("LoadResults: %v", err)
	}
	byID := make(map[string]schema.ResultRow, len(rows))
	for _, r := range rows {
		byID[r.ID] = r
	}
	if byID["r1"].RequestID != "" || byID["r1"].RetryAfter != "" || byID["r1"].ErrorCode != "" {
		t.Fatalf("expected echoed API key metadata stripped on 429, got %+v", byID["r1"])
	}
	if byID["r2"].RequestID != "" || byID["r2"].RetryAfter != "" || byID["r2"].FinishReason != "" {
		t.Fatalf("expected echoed API key metadata stripped on 200, got %+v", byID["r2"])
	}
	for _, name := range []string{"manifest.json", "results.jsonl"} {
		data, err := os.ReadFile(filepath.Join(outDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if strings.Contains(string(data), secretKey) {
			t.Fatalf("%s leaked echoed API key", name)
		}
	}

	badCfg := RunConfig{TargetURL: srv.URL, APIKey: "secret ", MaxWorkers: 1}
	if _, err := badCfg.NormalizeAndValidate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for API key with trailing whitespace, got %v", err)
	}
}

func TestExecuteRequestBufferedCompletionPastDrainCutoffBecomesTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer srv.Close()

	cfg := RunConfig{TargetURL: srv.URL, MaxWorkers: 1, RunID: "run-cutoff"}
	if _, err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatalf("NormalizeAndValidate: %v", err)
	}

	job := dispatchJob{
		index: 0,
		req: schema.ScheduledRequest{
			ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload(),
		},
		scheduledNS: 0,
		dispatchNS:  0,
	}

	// Set drainCutoffNS to 1ns while allowing the HTTP call to complete with a live context.
	row := executeRequest(context.Background(), srv.Client(), srv.URL+chatCompletionsPath, cfg, time.Now().Add(-5*time.Millisecond), 1, job, nil)
	if row.ClientStatus != schema.ClientStatusTimeout || row.TransportErrorKind != "deadline_exceeded" {
		t.Fatalf("expected ok past drain cutoff converted to timeout, got %+v", row)
	}
}

func TestRunWithTraceTokenAndSingleWorker(t *testing.T) {
	const (
		traceToken = "test-trace-token-0123456789abcdef"
		ticket     = "one-use-ticket-for-single-worker"
	)

	ticketSeen := make(chan string, 1)
	chatDone := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/trace":
			if r.Header.Get("Authorization") != "Bearer "+traceToken {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			_, _ = fmt.Fprintf(w, "data: {\"stage\":\"ready\",\"detail\":%q,\"us\":0}\n\n", ticket)
			flusher.Flush()
			<-chatDone
			_, _ = fmt.Fprintf(w, "data: {\"stage\":\"request\",\"detail\":\"gw-req-1\",\"us\":10}\n\n")
			_, _ = fmt.Fprintf(w, "data: {\"stage\":\"first\",\"us\":5000}\n\n")
			_, _ = fmt.Fprintf(w, "data: {\"stage\":\"result\",\"detail\":\"completed\",\"value\":200,\"us\":10000}\n\n")
			_, _ = fmt.Fprintf(w, "data: {\"stage\":\"end\",\"us\":10100}\n\n")
			flusher.Flush()
		case chatCompletionsPath:
			got := r.Header.Get("X-Trace-Ticket")
			ticketSeen <- got
			// Echo ticket in X-Request-ID to verify runner redacts it from results.jsonl.
			w.Header().Set("X-Request-ID", got)
			writeSSEOK(w)
			close(chatDone)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	outDir := t.TempDir()
	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "trace-single-worker",
		Split:              "fixture",
		MeasuredWindowMS:   500,
		DrainTimeoutMS:     5000,
		MaxStartDelayMS:    500,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 500, TargetRPS: 1}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 5000, E2EDeadlineMS: 5000}},
		Requests: []schema.ScheduledRequest{{
			ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`),
		}},
	}

	_, err := Run(context.Background(), sched, "abc", RunConfig{
		TargetURL:  srv.URL,
		TraceToken: traceToken,
		MaxWorkers: 1,
		OutputDir:  outDir,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if got := <-ticketSeen; got != ticket {
		t.Fatalf("chat request X-Trace-Ticket = %q, want %q", got, ticket)
	}

	traceBytes, err := os.ReadFile(filepath.Join(outDir, "traces.jsonl"))
	if err != nil {
		t.Fatalf("read traces.jsonl: %v", err)
	}
	if strings.Contains(string(traceBytes), ticket) || strings.Contains(string(traceBytes), traceToken) {
		t.Fatalf("secret or ticket leaked in traces.jsonl: %s", traceBytes)
	}
	if !strings.Contains(string(traceBytes), `"saw_end":true`) {
		t.Fatalf("expected complete trace in traces.jsonl: %s", traceBytes)
	}
	resultsBytes, err := os.ReadFile(filepath.Join(outDir, "results.jsonl"))
	if err != nil {
		t.Fatalf("read results.jsonl: %v", err)
	}
	if strings.Contains(string(resultsBytes), ticket) || strings.Contains(string(resultsBytes), traceToken) {
		t.Fatalf("secret or ticket leaked in results.jsonl: %s", resultsBytes)
	}
}

func TestRunExternalCancelDuringPendingArrivals(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSEOK(w)
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "cancel",
		Split:              "fixture",
		MeasuredWindowMS:   500,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 500}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Requests: []schema.ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeStreamPayload()},
			{ID: "r2", Caller: "dev", IntervalID: "i1", ArrivalMS: 400, Payload: makeStreamPayload()},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	res, err := Run(ctx, sched, testSHA("f"), RunConfig{
		TargetURL:  srv.URL,
		MaxWorkers: 2,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if !res.Manifest.ForcedTermination {
		t.Fatalf("expected ForcedTermination=true on external cancellation")
	}
	if res.Rows[1].ClientStatus != schema.ClientStatusMissedStart || res.Rows[1].MissedStartReason != schema.MissedStartRunCanceled {
		t.Fatalf("expected pending arrival marked run_canceled, got %+v", res.Rows[1])
	}
}

func TestRunWarmupTransportFailureClassifiedNotCanceled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	targetURL := srv.URL
	srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "warmup-err",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     50,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers:            map[string]schema.CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Warmup:             []schema.WarmupRequest{{ID: "w1", Caller: "dev", Payload: makeJSONPayload()}},
		Requests:           []schema.ScheduledRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()}},
	}

	_, err := Run(context.Background(), sched, testSHA("0"), RunConfig{
		TargetURL:  targetURL,
		MaxWorkers: 1,
	})
	if err == nil || strings.Contains(err.Error(), "canceled") {
		t.Fatalf("expected non-canceled transport error on closed server, got %v", err)
	}
}

func TestRunCancelsTricklingStreamAtDrainDeadline(t *testing.T) {
	beforeGoroutines := runtime.NumGoroutine()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tick\"}}]}\n\n")
		flusher.Flush()

		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if _, err := fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tick\"}}]}\n\n"); err != nil {
					return
				}
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "trickle",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     150,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Requests:           []schema.ScheduledRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeStreamPayload()}},
	}

	start := time.Now()
	res, err := Run(context.Background(), sched, testSHA("1"), RunConfig{
		TargetURL:  srv.URL,
		MaxWorkers: 2,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("trickling stream hung past drain deadline: %v", elapsed)
	}
	if res.Rows[0].ClientStatus != schema.ClientStatusTimeout {
		t.Fatalf("expected timeout on trickling stream, got %+v", res.Rows[0])
	}
	if res.Manifest.ForcedTermination {
		t.Fatalf("drain deadline cutoff should not mark ForcedTermination")
	}

	time.Sleep(50 * time.Millisecond)
	if got := runtime.NumGoroutine(); got > beforeGoroutines+8 {
		t.Fatalf("possible goroutine leak: before=%d after=%d", beforeGoroutines, got)
	}
}

func TestRunBurstAndWorkerExhaustedWithoutQueue(t *testing.T) {
	release := make(chan struct{})
	var started atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started.Add(1)
		<-release
		writeSSEOK(w)
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "burst",
		Split:              "fixture",
		MeasuredWindowMS:   100,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 100}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Requests: []schema.ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeStreamPayload()},
			{ID: "r2", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeStreamPayload()},
			{ID: "r3", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeStreamPayload()},
		},
	}

	go func() {
		time.Sleep(80 * time.Millisecond)
		close(release)
	}()

	res, err := Run(context.Background(), sched, testSHA("2"), RunConfig{
		TargetURL:  srv.URL,
		MaxWorkers: 2,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if started.Load() != 2 || res.Manifest.PeakActiveWorkers != 2 {
		t.Fatalf("expected exactly 2 workers active, started=%d peak=%d", started.Load(), res.Manifest.PeakActiveWorkers)
	}

	var missed int
	for _, row := range res.Rows {
		if row.ClientStatus == schema.ClientStatusMissedStart && row.MissedStartReason == schema.MissedStartWorkerExhausted {
			missed++
		}
	}
	if missed != 1 {
		t.Fatalf("expected 1 worker_exhausted missed start, got %d (%+v)", missed, res.Rows)
	}
}

func TestRunLateStartAfterAdmissionKeepsOutcome(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "late-after-admit",
		Split:              "fixture",
		MeasuredWindowMS:   200,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    10,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 200}},
		Callers:            map[string]schema.CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Requests:           []schema.ScheduledRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()}},
	}

	res, err := Run(context.Background(), sched, testSHA("3"), RunConfig{
		TargetURL:  srv.URL,
		MaxWorkers: 1,
		beforeRequestDo: func(_ string) {
			time.Sleep(30 * time.Millisecond)
		},
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if res.Rows[0].ClientStatus != schema.ClientStatusOK {
		t.Fatalf("expected real outcome kept, got %+v", res.Rows[0])
	}
}

func TestRunDoesNotReplayPostOnDrop(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"choices":[{"message":{"content":"first"},"finish_reason":"stop"}]}`)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			return
		}
		_ = conn.Close()
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "no-replay",
		Split:              "fixture",
		MeasuredWindowMS:   200,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 200}},
		Callers:            map[string]schema.CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Requests: []schema.ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()},
			{ID: "r2", Caller: "dev", IntervalID: "i1", ArrivalMS: 50, Payload: makeJSONPayload()},
		},
	}

	res, err := Run(context.Background(), sched, testSHA("4"), RunConfig{
		TargetURL:        srv.URL,
		ConnectionPolicy: schema.ConnectionPolicyKeepAlive,
		MaxWorkers:       1,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("POST was replayed: hits=%d, want 2", hits.Load())
	}
	if res.Rows[1].ClientStatus != schema.ClientStatusTransportError {
		t.Fatalf("expected transport_error on dropped connection, got %+v", res.Rows[1])
	}
	if res.Rows[0].ConnReused == nil || *res.Rows[0].ConnReused {
		t.Fatalf("expected first request conn_reused=false, got %v", res.Rows[0].ConnReused)
	}
	if res.Rows[0].WroteRequestNS == nil || res.Rows[0].ResponseHeaderNS == nil {
		t.Fatalf("expected httptrace timestamps captured on first request: %+v", res.Rows[0])
	}
}

func TestResultSinkFailuresCleanUpAndPreserveExisting(t *testing.T) {
	assertNoTempFiles := func(t *testing.T, dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir %s: %v", dir, err)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".results-") {
				t.Fatalf("temp file leaked: %s", entry.Name())
			}
		}
	}

	assertExistingPreserved := func(t *testing.T, path string, want []byte) {
		t.Helper()
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read existing %s: %v", path, err)
		}
		if string(got) != string(want) {
			t.Fatalf("existing %s modified: got %q, want %q", path, got, want)
		}
	}

	t.Run("encode failure cleans up temp file and preserves results.jsonl", func(t *testing.T) {
		dir := t.TempDir()
		finalPath := filepath.Join(dir, "results.jsonl")
		existing := []byte("{\"id\":\"existing\"}\n")
		if err := os.WriteFile(finalPath, existing, 0o644); err != nil {
			t.Fatalf("write existing: %v", err)
		}

		sink, err := newResultSink(dir, 1)
		if err != nil {
			t.Fatalf("newResultSink: %v", err)
		}

		badVal := math.NaN()
		sink.record(0, schema.ResultRow{
			ID:      "r-nan",
			Timings: &schema.Timings{PromptMS: &badVal},
		})

		if _, _, err := sink.finish(finalPath); err == nil {
			t.Fatalf("expected encode failure from finish")
		}
		assertNoTempFiles(t, dir)
		assertExistingPreserved(t, finalPath, existing)
	})

	t.Run("flush failure cleans up temp file and preserves results.jsonl", func(t *testing.T) {
		dir := t.TempDir()
		finalPath := filepath.Join(dir, "results.jsonl")
		existing := []byte("{\"id\":\"existing\"}\n")
		if err := os.WriteFile(finalPath, existing, 0o644); err != nil {
			t.Fatalf("write existing: %v", err)
		}

		sink, err := newResultSink(dir, 1)
		if err != nil {
			t.Fatalf("newResultSink: %v", err)
		}

		sink.record(0, schema.ResultRow{ID: "r-ok", ClientStatus: schema.ClientStatusOK})
		// Close the underlying fd so bufio.Writer.Flush fails on commit.
		if err := sink.file.Close(); err != nil {
			t.Fatalf("close temp file: %v", err)
		}

		if _, _, err := sink.finish(finalPath); err == nil {
			t.Fatalf("expected flush failure from finish")
		}
		assertNoTempFiles(t, dir)
		assertExistingPreserved(t, finalPath, existing)
	})

	t.Run("rename failure cleans up temp file and preserves destination", func(t *testing.T) {
		dir := t.TempDir()
		finalPath := filepath.Join(dir, "results.jsonl")
		if err := os.Mkdir(finalPath, 0o755); err != nil {
			t.Fatalf("mkdir destination: %v", err)
		}
		sentinel := filepath.Join(finalPath, "keep.txt")
		if err := os.WriteFile(sentinel, []byte("keep"), 0o644); err != nil {
			t.Fatalf("write sentinel: %v", err)
		}

		sink, err := newResultSink(dir, 1)
		if err != nil {
			t.Fatalf("newResultSink: %v", err)
		}

		sink.record(0, schema.ResultRow{ID: "r-ok", ClientStatus: schema.ClientStatusOK})
		if _, _, err := sink.finish(finalPath); err == nil {
			t.Fatalf("expected rename failure from finish")
		}
		assertNoTempFiles(t, dir)
		assertExistingPreserved(t, sentinel, []byte("keep"))
	})
}

func TestRunEvidenceStartFailureStopsWorkers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	prev := startEvidence
	wantErr := errors.New("injected evidence start failure")
	startEvidence = func(_ context.Context, _ time.Time, _ evidence.Config) (*evidence.Sampler, error) {
		return nil, wantErr
	}
	t.Cleanup(func() { startEvidence = prev })

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "ev-start-fail",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     50,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 50, E2EDeadlineMS: 50}},
		Requests: []schema.ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeStreamPayload()},
		},
	}

	before := runtime.NumGoroutine()
	_, err := Run(context.Background(), sched, testSHA("1"), RunConfig{
		TargetURL:  srv.URL,
		MaxWorkers: 6,
		OutputDir:  t.TempDir(),
		MetricsURL: srv.URL + "/v1/metrics",
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}

	// Allow runtime scheduler a brief moment to reclaim exited goroutines.
	deadline := time.Now().Add(500 * time.Millisecond)
	for runtime.NumGoroutine() > before+1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Fatalf("goroutines leaked after evidence.Start failure: before=%d after=%d", before, after)
	}
}
