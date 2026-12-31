package runner_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/therealshek/llmgate/internal/eval/evidence"
	"github.com/therealshek/llmgate/internal/eval/runner"
	"github.com/therealshek/llmgate/internal/eval/schema"
	"github.com/therealshek/llmgate/internal/eval/score"
)

func testSHA(ch string) string { return strings.Repeat(ch, 64) }

func writeSSEOK(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Request-ID", "req-test-1")
	_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n")
	_, _ = fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1}}\n\n")
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
}

func TestRunWarmupAPIKeyAndScoreRoundTrip(t *testing.T) {
	const secretKey = "lg_super_secret_do_not_persist"
	const warmupKey = "lg_warmup_secret"
	var order []string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Messages) == 0 {
			t.Error("missing request message")
			return
		}

		want := secretKey
		if body.Messages[0].Content == "warmup" {
			want = warmupKey
		}

		if r.Header.Get("Authorization") != "Bearer "+want {
			t.Error("wrong caller credential")
			http.Error(w, "bad auth", http.StatusUnauthorized)
			return
		}

		mu.Lock()
		order = append(order, body.Messages[0].Content)
		mu.Unlock()
		writeSSEOK(w)
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "roundtrip",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers: map[string]schema.CallerSLO{
			"dev":       {TTFTDeadlineMS: 500, E2EDeadlineMS: 500},
			"assistant": {E2EDeadlineMS: 500},
		},
		Warmup: []schema.WarmupRequest{
			{ID: "w1", Caller: "assistant", Payload: json.RawMessage(`{"model":"m","stream":true,"messages":[{"role":"user","content":"warmup"}]}`)},
		},
		Requests: []schema.ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: json.RawMessage(`{"model":"m","stream":true,"messages":[{"role":"user","content":"measured"}]}`)},
		},
	}

	for _, keys := range []map[string]string{
		{"dev": secretKey},
		{"dev": secretKey, "other": warmupKey},
		{"dev": secretKey, "assistant": secretKey},
	} {
		cfg := runner.RunConfig{TargetURL: srv.URL, CallerKeys: keys, MaxWorkers: 1}
		if _, err := runner.Run(t.Context(), sched, testSHA("d"), cfg); !errors.Is(err, runner.ErrInvalidConfig) {
			t.Fatalf("expected caller credential error, got %v", err)
		}
	}

	outDir := t.TempDir()
	res, err := runner.Run(context.Background(), sched, testSHA("d"), runner.RunConfig{
		TargetURL:  srv.URL,
		CallerKeys: map[string]string{"dev": secretKey, "assistant": warmupKey},
		MaxWorkers: 2,
		OutputDir:  outDir,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	mu.Lock()
	if len(order) != 2 || order[0] != "warmup" || order[1] != "measured" {
		t.Fatalf("unexpected request order: %v", order)
	}
	mu.Unlock()

	for _, name := range []string{"manifest.json", "results.jsonl"} {
		data, err := os.ReadFile(filepath.Join(outDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if strings.Contains(string(data), secretKey) || strings.Contains(string(data), warmupKey) {
			t.Fatalf("%s leaked API key", name)
		}
	}

	manifest, err := schema.LoadManifest(filepath.Join(outDir, "manifest.json"))
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if len(manifest.WarmupResults) != 1 || manifest.WarmupResults[0].ID != "w1" || manifest.WarmupResults[0].ClientStatus != schema.ClientStatusOK {
		t.Fatalf("unexpected warmup_results: %+v", manifest.WarmupResults)
	}
	if manifest.WarmupResults[0].RequestID != "req-test-1" || manifest.WarmupResults[0].PromptTokens == nil || *manifest.WarmupResults[0].PromptTokens != 3 {
		t.Fatalf("expected warmup metadata captured, got %+v", manifest.WarmupResults[0])
	}
	rows, resultsSHA, err := schema.LoadResults(filepath.Join(outDir, "results.jsonl"))
	if err != nil {
		t.Fatalf("LoadResults: %v", err)
	}
	if res.Rows != nil {
		t.Fatalf("expected streaming run with OutputDir not to retain in-memory Rows")
	}
	proj := schema.BuildProjection(sched, testSHA("d"))
	report := score.Score(proj, manifest, rows, resultsSHA)
	if report.Integrity.Status != score.VerdictPass || report.GeneratorValidity.Status != score.VerdictValid || report.Overall.OnTime != 1 {
		t.Fatalf("unexpected report: integrity=%+v gen=%+v overall=%+v", report.Integrity, report.GeneratorValidity, report.Overall)
	}
	if rows[0].RequestID != "req-test-1" {
		t.Fatalf("expected X-Request-ID captured, got %q", rows[0].RequestID)
	}
	if rows[0].WroteRequestNS == nil || rows[0].ResponseHeaderNS == nil || rows[0].ConnReused == nil {
		t.Fatalf("expected httptrace fields captured, got %+v", rows[0])
	}
}

func TestRunCalibrationFastServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSEOK(w)
	}))
	defer srv.Close()

	const count = 20
	reqs := make([]schema.ScheduledRequest, 0, count)
	for i := range count {
		reqs = append(reqs, schema.ScheduledRequest{
			ID:         fmt.Sprintf("cal-%02d", i),
			Caller:     "dev",
			IntervalID: "cal",
			ArrivalMS:  int64(i * 10),
			Payload:    json.RawMessage(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`),
		})
	}

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "calibration",
		Split:              "fixture",
		MeasuredWindowMS:   250,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    25,
		Intervals:          []schema.Interval{{ID: "cal", StartMS: 0, EndMS: 250, TargetRPS: 100}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 200, E2EDeadlineMS: 200}},
		Requests:           reqs,
	}

	res, err := runner.Run(context.Background(), sched, testSHA("5"), runner.RunConfig{
		TargetURL:        srv.URL,
		ConnectionPolicy: schema.ConnectionPolicyKeepAlive,
		MaxWorkers:       8,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	report := score.Score(schema.BuildProjection(sched, testSHA("5")), res.Manifest, res.Rows, res.Manifest.ResultsSHA256)
	if report.Integrity.Status != score.VerdictPass || report.GeneratorValidity.Status != score.VerdictValid {
		t.Fatalf("calibration failed: integrity=%+v gen=%+v start_delay=%+v",
			report.Integrity, report.GeneratorValidity, report.Overall.StartDelayMS)
	}
	if report.Overall.OnTime != count {
		t.Fatalf("expected all %d calibration requests on time, got %d", count, report.Overall.OnTime)
	}
}

func TestRunEvidenceSidecarAnchoredToT0(t *testing.T) {
	polled := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/metrics":
			_, _ = fmt.Fprint(w, "gateway_active_streams 1\ngateway_queue_depth 0\n")
			select {
			case polled <- struct{}{}:
			default:
			}
		default:
			select {
			case <-polled:
			case <-r.Context().Done():
			}
			writeSSEOK(w)
		}
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "evidence-sidecar",
		Split:              "fixture",
		MeasuredWindowMS:   80,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 80}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Requests: []schema.ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: json.RawMessage(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)},
		},
	}

	outDir := t.TempDir()
	_, err := runner.Run(context.Background(), sched, testSHA("e"), runner.RunConfig{
		TargetURL:        srv.URL,
		MaxWorkers:       2,
		OutputDir:        outDir,
		MetricsURL:       srv.URL + "/v1/metrics",
		EvidenceInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(outDir, "evidence.jsonl"))
	if err != nil {
		t.Fatalf("read evidence.jsonl: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) == 0 || lines[0] == "" {
		t.Fatal("expected at least one evidence sample")
	}

	var sample evidence.Sample
	if err := json.Unmarshal([]byte(lines[0]), &sample); err != nil {
		t.Fatalf("unmarshal evidence sample: %v", err)
	}
	if sample.Status != evidence.StatusOK || sample.OffsetNS < 0 || sample.Metrics == nil || sample.Metrics.ActiveStreams == nil {
		t.Fatalf("unexpected evidence sample: %+v", sample)
	}
}

func TestRunEvidenceCloseErrorPreservesResults(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/metrics":
			_, _ = fmt.Fprint(w, "gateway_active_streams 1\n")
		default:
			writeSSEOK(w)
		}
	}))
	defer srv.Close()

	sched := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       "evidence-close-fail",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Requests: []schema.ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: json.RawMessage(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)},
		},
	}

	outDir := t.TempDir()
	// Pre-create evidence.jsonl as a directory so atomic rename fails during Close().
	if err := os.Mkdir(filepath.Join(outDir, "evidence.jsonl"), 0o755); err != nil {
		t.Fatalf("mkdir evidence.jsonl: %v", err)
	}

	_, err := runner.Run(context.Background(), sched, testSHA("f"), runner.RunConfig{
		TargetURL:        srv.URL,
		MaxWorkers:       2,
		OutputDir:        outDir,
		MetricsURL:       srv.URL + "/v1/metrics",
		EvidenceInterval: 25 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("expected evidence Close error when evidence.jsonl is a directory")
	}

	rows, _, loadErr := schema.LoadResults(filepath.Join(outDir, "results.jsonl"))
	if loadErr != nil {
		t.Fatalf("expected results.jsonl to be preserved on evidence Close failure: %v", loadErr)
	}
	if len(rows) != 1 || rows[0].ClientStatus != schema.ClientStatusOK {
		t.Fatalf("unexpected preserved rows: %+v", rows)
	}
}
