package analyze

import (
	"strings"
	"testing"

	"github.com/therealshek/llmgate/internal/eval/schema"
	"github.com/therealshek/llmgate/internal/eval/tracecapture"
)

func i64(v int64) *int64     { return &v }
func f64(v float64) *float64 { return &v }
func i32(v int) *int         { return &v }

func TestBuildSeparatesQueueWaitFirstSSEAndClockOrigin(t *testing.T) {
	row := schema.ResultRow{
		RunID:            "run-1",
		ID:               "req-0001",
		Caller:           "dev",
		IntervalID:       "iv-1",
		Stream:           true,
		RequestID:        "gw-1",
		ScheduledNS:      1_000_000,
		ActualStartNS:    i64(2_000_000),
		FirstTextNS:      i64(42_000_000),
		LastTextNS:       i64(142_000_000),
		EndNS:            i64(145_000_000),
		HTTPStatus:       i32(200),
		ClientStatus:     schema.ClientStatusOK,
		FinishReason:     "stop",
		CompletionTokens: i64(11),
		Timings: &schema.Timings{
			PredictedPerSecond: f64(98.5),
		},
	}

	// Start retained events at Micros=5000 (simulating an omitted opening event)
	// to verify gateway timestamps keep their original request-start origin.
	traceRec := tracecapture.Record{
		RunID:     "run-1",
		ID:        "req-0001",
		RequestID: "gw-1",
		Status:    tracecapture.StatusComplete,
		SawEnd:    true,
		Events: []tracecapture.Event{
			{Stage: "attempt", Attempt: 1, Micros: 5000},
			{Stage: "select", Backend: "gpu", Micros: 5100},
			{Stage: "wait", Micros: 5200},
			{Stage: "slot", Backend: "gpu", Micros: 15200},
			{Stage: "generate", Backend: "gpu", Micros: 16500},
			{Stage: "first", Micros: 26500},
			{Stage: "result", Micros: 136500},
			{Stage: "release", Backend: "gpu", Micros: 136600},
			{Stage: "log", Micros: 137600},
			{Stage: "settle", Micros: 138600},
		},
	}

	entries, err := Build([]schema.ResultRow{row}, Options{
		Traces: []tracecapture.Record{traceRec},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("got %d entries, want 1", len(entries))
	}

	e := entries[0]
	if e.FirstTextMS == nil || *e.FirstTextMS != 40.0 {
		t.Fatalf("client first_text_ms = %v, want 40.0", e.FirstTextMS)
	}
	if e.CompletionMS == nil || *e.CompletionMS != 143.0 {
		t.Fatalf("client completion_ms = %v, want 143.0", e.CompletionMS)
	}
	if e.EstDecodeTPS == nil || *e.EstDecodeTPS != 100.0 {
		t.Fatalf("est_decode_tps = %v, want 100.0", e.EstDecodeTPS)
	}
	if e.Gateway == nil {
		t.Fatal("expected gateway trace summary")
	}
	if e.Gateway.QueueWaitMS == nil || *e.Gateway.QueueWaitMS != 10.0 || e.Gateway.QueueWaitPartial {
		t.Fatalf("queue_wait_ms = %v partial=%t, want 10.0 false", e.Gateway.QueueWaitMS, e.Gateway.QueueWaitPartial)
	}
	if e.Gateway.FirstSSEEventMS == nil || *e.Gateway.FirstSSEEventMS != 26.5 {
		t.Fatalf("first_sse_event_ms = %v, want 26.5 (original gateway clock origin)", e.Gateway.FirstSSEEventMS)
	}
	if e.Gateway.LastObservedStageMS == nil || *e.Gateway.LastObservedStageMS != 138.6 {
		t.Fatalf("last_stage_ms = %v, want 138.6", e.Gateway.LastObservedStageMS)
	}

	text := FormatText(entries)
	for _, want := range []string{
		"req-0001  ok (http 200, stop)",
		"first nonempty text    40.00ms",
		"completion             143.00ms",
		"decode speed           100.00 tok/s (est.)",
		"engine speed           98.50 tok/s",
		"gateway (ms from gateway start)",
		"queue wait             10.00ms",
		"first sse event        26.50ms",
		"last stage             138.60ms",
		"attempt 1 (gpu)",
		"queue_wait           10.00ms",
		"gen_to_first_sse     10.00ms",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("text missing %q:\n%s", want, text)
		}
	}
}

func TestBuildFlagsMissedStartWrongRunDuplicatesAndPartialQueueWait(t *testing.T) {
	row := schema.ResultRow{
		RunID:         "run-a",
		ID:            "req-1",
		Caller:        "dev",
		IntervalID:    "iv-1",
		Stream:        true,
		ScheduledNS:   0,
		ActualStartNS: i64(1_000_000),
		EndNS:         i64(51_000_000),
		ClientStatus:  schema.ClientStatusOK,
	}

	// missed_start must never attach a stale trace from a reused run_id.
	missed := row
	missed.ClientStatus = schema.ClientStatusMissedStart
	entries, err := Build([]schema.ResultRow{missed}, Options{
		Traces: []tracecapture.Record{{RunID: "run-a", ID: "req-1", Status: tracecapture.StatusComplete, SawEnd: true}},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	if entries[0].Gateway != nil {
		t.Fatalf("expected nil gateway trace for missed_start, got %+v", entries[0].Gateway)
	}

	// Wrong-run trace must not attach.
	entries, err = Build([]schema.ResultRow{row}, Options{
		Traces: []tracecapture.Record{{RunID: "run-b", ID: "req-1", Status: tracecapture.StatusComplete, SawEnd: true}},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	if entries[0].Gateway == nil || entries[0].Gateway.Status != "missing" {
		t.Fatalf("expected missing gateway trace for different run_id, got %+v", entries[0].Gateway)
	}

	// Duplicate trace records for the same (RunID, ID) must fail.
	if _, err := Build([]schema.ResultRow{row}, Options{
		Traces: []tracecapture.Record{
			{RunID: "run-a", ID: "req-1", Status: tracecapture.StatusComplete, SawEnd: true},
			{RunID: "run-a", ID: "req-1", Status: tracecapture.StatusComplete, SawEnd: true},
		},
	}); err == nil {
		t.Fatal("expected error for duplicate trace record")
	}

	// Mismatched manifest digest must fail.
	if _, err := Build([]schema.ResultRow{row}, Options{
		Manifest:      &schema.Manifest{RunID: "run-a", ResultsSHA256: "expected"},
		ResultsSHA256: "actual",
	}); err == nil {
		t.Fatal("expected error for mismatched results_sha256")
	}

	// Unmatched wait on attempt 1 + matched wait on attempt 2 must be flagged partial and keep attempt labels separate.
	entries, err = Build([]schema.ResultRow{row}, Options{
		Traces: []tracecapture.Record{{
			RunID:  "run-a",
			ID:     "req-1",
			Status: tracecapture.StatusComplete,
			SawEnd: true,
			Events: []tracecapture.Event{
				{Stage: "request", Micros: 0},
				{Stage: "attempt", Attempt: 1, Micros: 100},
				{Stage: "select", Backend: "gpu", Micros: 150},
				{Stage: "wait", Micros: 200},
				{Stage: "attempt", Attempt: 2, Micros: 5200},
				{Stage: "wait", Micros: 5300},
				{Stage: "slot", Backend: "cpu", Micros: 10300},
			},
		}},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	gw := entries[0].Gateway
	if gw == nil || !gw.QueueWaitPartial || gw.QueueWaitMS == nil || *gw.QueueWaitMS != 5.0 {
		t.Fatalf("expected partial queue wait 5.0ms, got %+v", gw)
	}
	text := FormatText(entries)
	if !strings.Contains(text, "(partial)") || !strings.Contains(text, "attempt 1 (gpu)") || !strings.Contains(text, "attempt 2 (cpu)") {
		t.Fatalf("unexpected failover output:\n%s", text)
	}

	// Reused run_id with different gateway request_id must be flagged as mismatch.
	rowWithReqID := row
	rowWithReqID.RequestID = "gw-new"
	entries, err = Build([]schema.ResultRow{rowWithReqID}, Options{
		Traces: []tracecapture.Record{{
			RunID: "run-a", ID: "req-1", RequestID: "gw-old", Status: tracecapture.StatusComplete, SawEnd: true,
		}},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	if entries[0].Gateway == nil || entries[0].Gateway.Status != "mismatch" {
		t.Fatalf("expected mismatch status for differing gateway request_id, got %+v", entries[0].Gateway)
	}

	// Event-bearing trace with missing request_id on either side must warn that binding is unverified.
	entries, err = Build([]schema.ResultRow{row}, Options{
		Traces: []tracecapture.Record{{
			RunID: "run-a", ID: "req-1", RequestID: "gw-old", Status: tracecapture.StatusComplete, SawEnd: true,
			Events: []tracecapture.Event{{Stage: "request", Micros: 0}},
		}},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	if !strings.Contains(FormatText(entries), "binding unverified") {
		t.Fatalf("expected binding unverified gap when result request_id is empty:\n%s", FormatText(entries))
	}

	// Cache hits must report both auth_cache and full auth, and backendless failover attempts must stay visible.
	entries, err = Build([]schema.ResultRow{row}, Options{
		Traces: []tracecapture.Record{{
			RunID: "run-a", ID: "req-1", Status: tracecapture.StatusComplete, SawEnd: true,
			Events: []tracecapture.Event{
				{Stage: "request", Micros: 0},
				{Stage: "cache", Micros: 200},
				{Stage: "auth", Micros: 500},
				{Stage: "attempt", Attempt: 1, Micros: 600},
				{Stage: "select", Backend: "gpu", Micros: 700},
				{Stage: "attempt", Attempt: 2, Micros: 1200},
			},
		}},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	text = FormatText(entries)
	for _, want := range []string{
		"auth_cache           0.20ms",
		"auth                 0.50ms",
		"attempt 2 (no backend selected)",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("expected %q in output:\n%s", want, text)
		}
	}
}
