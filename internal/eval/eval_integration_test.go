package eval

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestRunWarmupAPIKeyAndScoreRoundTrip(t *testing.T) {
	const secretKey = "lg_super_secret_do_not_persist"
	var order []string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+secretKey {
			http.Error(w, "bad auth", http.StatusUnauthorized)
			return
		}
		var body struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		order = append(order, body.Messages[0].Content)
		mu.Unlock()
		writeSSEOK(w)
	}))
	defer srv.Close()

	sched := Schedule{
		SchemaVersion:      ScheduleSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ExperimentID:       "roundtrip",
		Split:              "fixture",
		MeasuredWindowMS:   50,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    50,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 50}},
		Callers:            map[string]CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 500}},
		Warmup: []WarmupRequest{
			{ID: "w1", Caller: "dev", Payload: json.RawMessage(`{"model":"m","stream":true,"messages":[{"role":"user","content":"warmup"}]}`)},
		},
		Requests: []ScheduledRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Payload: json.RawMessage(`{"model":"m","stream":true,"messages":[{"role":"user","content":"measured"}]}`)},
		},
	}

	outDir := t.TempDir()
	res, err := Run(context.Background(), sched, testSHA("d"), RunConfig{
		TargetURL:  srv.URL,
		APIKey:     secretKey,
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
		if strings.Contains(string(data), secretKey) {
			t.Fatalf("%s leaked API key", name)
		}
	}

	manifest, err := LoadManifest(filepath.Join(outDir, "manifest.json"))
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	rows, resultsSHA, err := LoadResults(filepath.Join(outDir, "results.jsonl"))
	if err != nil {
		t.Fatalf("LoadResults: %v", err)
	}
	proj := BuildProjection(sched, testSHA("d"))
	report := Score(proj, manifest, rows, resultsSHA)
	if report.Integrity.Status != VerdictPass || report.GeneratorValidity.Status != VerdictValid || report.Overall.OnTime != 1 {
		t.Fatalf("unexpected report: integrity=%+v gen=%+v overall=%+v", report.Integrity, report.GeneratorValidity, report.Overall)
	}
	if res.Rows[0].RequestID != "req-test-1" {
		t.Fatalf("expected X-Request-ID captured, got %q", res.Rows[0].RequestID)
	}
}
