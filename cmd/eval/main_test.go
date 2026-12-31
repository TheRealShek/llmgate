package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/therealshek/llmgate/internal/eval/schema"
	"github.com/therealshek/llmgate/internal/eval/tracecapture"
)

func TestRunGenerateRejectsIdenticalOutAndProjectionPaths(t *testing.T) {
	dir := t.TempDir()
	same := filepath.Join(dir, "schedule.json")
	sameUnnormalized := filepath.Join(dir, ".", "schedule.json")

	err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "1",
		"-rates", "1",
		"-step-duration", "1s",
		"-out", same,
		"-projection-out", sameUnnormalized,
	})
	if err == nil {
		t.Fatal("expected error when -out and -projection-out resolve to the same path")
	}
	if _, statErr := os.Stat(same); !os.IsNotExist(statErr) {
		t.Fatalf("expected no output file to be written, stat err = %v", statErr)
	}

	linkDir := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, linkDir); err != nil {
		t.Fatalf("symlink parent dir: %v", err)
	}
	viaSymlink := filepath.Join(linkDir, "schedule.json")
	if err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "1",
		"-rates", "1",
		"-step-duration", "1s",
		"-out", same,
		"-projection-out", viaSymlink,
	}); err == nil {
		t.Fatal("expected error when -out and -projection-out alias through a symlinked parent dir")
	}
	if _, statErr := os.Stat(same); !os.IsNotExist(statErr) {
		t.Fatalf("expected no output file to be written for symlink alias, stat err = %v", statErr)
	}

	nestedReal := filepath.Join(dir, "new", "schedule.json")
	nestedLink := filepath.Join(linkDir, "new", "schedule.json")
	if err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "1",
		"-rates", "1",
		"-step-duration", "1s",
		"-out", nestedReal,
		"-projection-out", nestedLink,
	}); err == nil {
		t.Fatal("expected error when -out and -projection-out alias through a symlinked ancestor with missing subdir")
	}
	if _, statErr := os.Stat(nestedReal); !os.IsNotExist(statErr) {
		t.Fatalf("expected no nested output file to be written for symlink alias, stat err = %v", statErr)
	}
}

func TestRunGenerateProjectionMatchesProjectWarmupDigest(t *testing.T) {
	dir := t.TempDir()
	schedPath := filepath.Join(dir, "schedule.json")
	genProjPath := filepath.Join(dir, "gen-proj.json")
	cmdProjPath := filepath.Join(dir, "cmd-proj.json")

	if err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "42",
		"-rates", "1",
		"-step-duration", "1s",
		"-warmup-count", "1",
		"-out", schedPath,
		"-projection-out", genProjPath,
	}); err != nil {
		t.Fatalf("runGenerate failed: %v", err)
	}

	if err := runProject([]string{
		"-schedule", schedPath,
		"-out", cmdProjPath,
	}); err != nil {
		t.Fatalf("runProject failed: %v", err)
	}

	genProj, err := schema.LoadProjection(genProjPath)
	if err != nil {
		t.Fatalf("LoadProjection(gen): %v", err)
	}
	cmdProj, err := schema.LoadProjection(cmdProjPath)
	if err != nil {
		t.Fatalf("LoadProjection(project): %v", err)
	}
	if genProj.WarmupSHA256 != cmdProj.WarmupSHA256 {
		t.Fatalf("warmup_sha256 mismatch: generate=%s project=%s", genProj.WarmupSHA256, cmdProj.WarmupSHA256)
	}
	if genProj.ScheduleSHA256 != cmdProj.ScheduleSHA256 {
		t.Fatalf("schedule_sha256 mismatch: generate=%s project=%s", genProj.ScheduleSHA256, cmdProj.ScheduleSHA256)
	}
}

func TestRunEvalTraceRequiresEnvToken(t *testing.T) {
	dir := t.TempDir()
	schedPath := filepath.Join(dir, "schedule.json")
	if err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "1",
		"-rates", "1",
		"-step-duration", "1s",
		"-out", schedPath,
	}); err != nil {
		t.Fatalf("runGenerate: %v", err)
	}

	t.Setenv("GATEWAY_TRACE_TOKEN", "")
	err := runEval(context.Background(), []string{
		"-schedule", schedPath,
		"-target", "http://127.0.0.1:8080",
		"-out", filepath.Join(dir, "out"),
		"-trace",
	})
	if err == nil || !strings.Contains(err.Error(), "GATEWAY_TRACE_TOKEN") {
		t.Fatalf("expected GATEWAY_TRACE_TOKEN error, got %v", err)
	}
}

func TestRunAnalyzeReadsRunDirAndFiltersRequest(t *testing.T) {
	dir := t.TempDir()
	resultsPath := filepath.Join(dir, "results.jsonl")
	tracesPath := filepath.Join(dir, "traces.jsonl")
	manifestPath := filepath.Join(dir, "manifest.json")

	start := int64(1_000_000)
	first := int64(21_000_000)
	last := int64(121_000_000)
	end := int64(125_000_000)
	comp := int64(6)

	rows := []schema.ResultRow{
		{
			RunID:            "r1",
			ID:               "req-a",
			Caller:           "dev",
			IntervalID:       "iv-1",
			Stream:           true,
			ScheduledNS:      0,
			ActualStartNS:    &start,
			FirstTextNS:      &first,
			LastTextNS:       &last,
			EndNS:            &end,
			ClientStatus:     schema.ClientStatusOK,
			CompletionTokens: &comp,
		},
		{
			RunID:         "r1",
			ID:            "req-b",
			Caller:        "dev",
			IntervalID:    "iv-1",
			Stream:        false,
			ScheduledNS:   0,
			ActualStartNS: &start,
			EndNS:         &end,
			ClientStatus:  schema.ClientStatusOK,
		},
	}
	resultsSHA, err := schema.WriteJSONL(resultsPath, rows)
	if err != nil {
		t.Fatalf("WriteJSONL: %v", err)
	}
	if err := schema.WriteJSON(manifestPath, schema.Manifest{
		RunID:         "r1",
		ResultsSHA256: resultsSHA,
	}); err != nil {
		t.Fatalf("WriteJSON manifest: %v", err)
	}

	sink, err := tracecapture.NewSink(tracesPath)
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	sink.Record(tracecapture.Record{
		RunID:  "r1",
		ID:     "req-a",
		Status: tracecapture.StatusComplete,
		SawEnd: true,
		Events: []tracecapture.Event{
			{Stage: "request", Micros: 0},
			{Stage: "attempt", Attempt: 1, Micros: 500},
			{Stage: "wait", Micros: 1000},
			{Stage: "slot", Backend: "gpu", Micros: 6000},
			{Stage: "first", Micros: 16000},
			{Stage: "result", Micros: 116000},
		},
	})
	if err := sink.Finish(tracesPath); err != nil {
		t.Fatalf("Finish traces: %v", err)
	}

	origStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stdout = w
	runErr := runAnalyze([]string{
		"-run-dir", dir,
		"-request-id", "req-a",
	})
	_ = w.Close()
	os.Stdout = origStdout
	var buf bytes.Buffer
	_, _ = io.Copy(&buf, r)
	_ = r.Close()

	if runErr != nil {
		t.Fatalf("runAnalyze failed: %v", runErr)
	}
	out := buf.String()
	if strings.Contains(out, "req-b") {
		t.Fatalf("expected req-b to be filtered out:\n%s", out)
	}
	for _, want := range []string{
		"req-a  ok",
		"first nonempty text    20.00ms",
		"completion             124.00ms",
		"decode speed           50.00 tok/s (est.)",
		"gateway (ms from gateway start)",
		"first sse event        16.00ms",
		"queue wait             5.00ms",
		"last stage             116.00ms",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}
