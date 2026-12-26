package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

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

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "echo",
		Split:              "fixture",
		MeasuredWindowMS:   100,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 100}},
		Callers:            map[string]CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Requests: []ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()},
			{ID: "r2", Caller: "dev", IntervalID: "i1", ArrivalMS: 10, Payload: makeJSONPayload()},
		},
	}

	outDir := t.TempDir()
	res, err := Run(context.Background(), sched, testSHA("e"), RunConfig{
		TargetURL:  srv.URL,
		APIKey:     secretKey,
		MaxWorkers: 1,
		OutputDir:  outDir,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if res.Rows[0].RequestID != "" || res.Rows[0].RetryAfter != "" || res.Rows[0].ErrorCode != "" {
		t.Fatalf("expected echoed API key metadata stripped on 429, got %+v", res.Rows[0])
	}
	if res.Rows[1].RequestID != "" || res.Rows[1].RetryAfter != "" || res.Rows[1].FinishReason != "" {
		t.Fatalf("expected echoed API key metadata stripped on 200, got %+v", res.Rows[1])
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
		req: ScheduledRequest{
			ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload(),
		},
		scheduledNS: 0,
		dispatchNS:  0,
	}

	// Set drainCutoffNS to 1ns while allowing the HTTP call to complete with a live context.
	row := executeRequest(context.Background(), srv.Client(), srv.URL+chatCompletionsPath, cfg, time.Now().Add(-5*time.Millisecond), 1, job)
	if row.ClientStatus != ClientStatusTimeout || row.TransportErrorKind != "deadline_exceeded" {
		t.Fatalf("expected ok past drain cutoff converted to timeout, got %+v", row)
	}
}

func TestRunExternalCancelDuringPendingArrivals(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSEOK(w)
	}))
	defer srv.Close()

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "cancel",
		Split:              "fixture",
		MeasuredWindowMS:   500,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 500}},
		Callers:            map[string]CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Requests: []ScheduledRequest{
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
	if res.Rows[1].ClientStatus != ClientStatusMissedStart || res.Rows[1].MissedStartReason != MissedStartRunCanceled {
		t.Fatalf("expected pending arrival marked run_canceled, got %+v", res.Rows[1])
	}
}

func TestRunWarmupTransportFailureClassifiedNotCanceled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	targetURL := srv.URL
	srv.Close()

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "warmup-err",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     50,
		MaxStartDelayMS:    50,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers:            map[string]CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Warmup:             []WarmupRequest{{ID: "w1", Caller: "dev", Payload: makeJSONPayload()}},
		Requests:           []ScheduledRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()}},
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

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "trickle",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     150,
		MaxStartDelayMS:    50,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers:            map[string]CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Requests:           []ScheduledRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeStreamPayload()}},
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
	if res.Rows[0].ClientStatus != ClientStatusTimeout {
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

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "burst",
		Split:              "fixture",
		MeasuredWindowMS:   100,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 100}},
		Callers:            map[string]CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Requests: []ScheduledRequest{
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
		if row.ClientStatus == ClientStatusMissedStart && row.MissedStartReason == MissedStartWorkerExhausted {
			missed++
		}
	}
	if missed != 1 {
		t.Fatalf("expected 1 worker_exhausted missed start, got %d (%+v)", missed, res.Rows)
	}
}

func TestRunLateStartAfterAdmissionInvalidatesGeneratorButKeepsOutcome(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer srv.Close()

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "late-after-admit",
		Split:              "fixture",
		MeasuredWindowMS:   200,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    10,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 200}},
		Callers:            map[string]CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Requests:           []ScheduledRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()}},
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
	if res.Rows[0].ClientStatus != ClientStatusOK {
		t.Fatalf("expected real outcome kept, got %+v", res.Rows[0])
	}

	report := Score(BuildProjection(sched, testSHA("3")), res.Manifest, res.Rows, res.Manifest.ResultsSHA256)
	if report.Integrity.Status != VerdictPass {
		t.Fatalf("expected integrity pass: %v", report.Integrity.Reasons)
	}
	if report.GeneratorValidity.Status != VerdictInvalid {
		t.Fatalf("expected generator invalid for late start after admission")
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

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "no-replay",
		Split:              "fixture",
		MeasuredWindowMS:   200,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 200}},
		Callers:            map[string]CallerSLO{"dev": {E2EDeadlineMS: 500}},
		Requests: []ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: makeJSONPayload()},
			{ID: "r2", Caller: "dev", IntervalID: "i1", ArrivalMS: 50, Payload: makeJSONPayload()},
		},
	}

	res, err := Run(context.Background(), sched, testSHA("4"), RunConfig{
		TargetURL:        srv.URL,
		ConnectionPolicy: ConnectionPolicyKeepAlive,
		MaxWorkers:       1,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("POST was replayed: hits=%d, want 2", hits.Load())
	}
	if res.Rows[1].ClientStatus != ClientStatusTransportError {
		t.Fatalf("expected transport_error on dropped connection, got %+v", res.Rows[1])
	}
}

func TestRunCalibrationFastServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSEOK(w)
	}))
	defer srv.Close()

	const count = 20
	reqs := make([]ScheduledRequest, 0, count)
	for i := range count {
		reqs = append(reqs, ScheduledRequest{
			ID:         fmt.Sprintf("cal-%02d", i),
			Caller:     "dev",
			IntervalID: "cal",
			ArrivalMS:  int64(i * 10),
			Payload:    makeStreamPayload(),
		})
	}

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "calibration",
		Split:              "fixture",
		MeasuredWindowMS:   250,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    25,
		Intervals:          []Interval{{ID: "cal", StartMS: 0, EndMS: 250, TargetRPS: 100}},
		Callers:            map[string]CallerSLO{"dev": {TTFTDeadlineMS: 200, E2EDeadlineMS: 200}},
		Requests:           reqs,
	}

	res, err := Run(context.Background(), sched, testSHA("5"), RunConfig{
		TargetURL:        srv.URL,
		ConnectionPolicy: ConnectionPolicyKeepAlive,
		MaxWorkers:       8,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	report := Score(BuildProjection(sched, testSHA("5")), res.Manifest, res.Rows, res.Manifest.ResultsSHA256)
	if report.Integrity.Status != VerdictPass || report.GeneratorValidity.Status != VerdictValid {
		t.Fatalf("calibration failed: integrity=%+v gen=%+v start_delay=%+v",
			report.Integrity, report.GeneratorValidity, report.Overall.StartDelayMS)
	}
	if report.Overall.OnTime != count {
		t.Fatalf("expected all %d calibration requests on time, got %d", count, report.Overall.OnTime)
	}
}
