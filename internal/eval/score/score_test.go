package score

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/therealshek/llmgate/internal/eval/schema"
)

func intPtr(v int) *int       { return &v }
func int64Ptr(v int64) *int64 { return &v }

func testSHA(ch string) string { return strings.Repeat(ch, 64) }

func testResultsSHA(t *testing.T, rows []schema.ResultRow) string {
	t.Helper()
	data, err := schema.MarshalJSONL(rows)
	if err != nil {
		t.Fatalf("MarshalJSONL: %v", err)
	}
	return schema.SHA256Hex(data)
}

func TestScoreSpecHundredRequestExample(t *testing.T) {
	// 100 requests over 20s: 65 on-time, 10 late, 5 broken streams, 20 rejected => 65% on-time, 3.25 goodput.
	var projReqs []schema.ProjectionRequest
	var rows []schema.ResultRow
	for i := range 100 {
		id := fmt.Sprintf("r-%03d", i)
		arrivalMS := int64(i * 200)
		projReqs = append(projReqs, schema.ProjectionRequest{
			ID: id, Caller: "dev", IntervalID: "load", ArrivalMS: arrivalMS, Stream: true,
		})

		schedNS := arrivalMS * schema.MSToNS
		row := schema.ResultRow{
			RunID: "run-1", ID: id, Caller: "dev", IntervalID: "load", Stream: true,
			ScheduledNS:   schedNS,
			DispatchNS:    int64Ptr(schedNS + schema.MSToNS),
			ActualStartNS: int64Ptr(schedNS + schema.MSToNS),
			StartLagNS:    int64Ptr(schema.MSToNS),
		}

		switch {
		case i < 65:
			row.HTTPStatus = intPtr(200)
			row.ClientStatus = schema.ClientStatusOK
			row.SawDone = true
			row.SawNonemptyText = true
			row.FinishReason = "stop"
			row.FirstTextNS = int64Ptr(schedNS + 500*schema.MSToNS)
			row.LastTextNS = int64Ptr(schedNS + 900*schema.MSToNS)
			row.EndNS = int64Ptr(schedNS + 1000*schema.MSToNS)
			row.PromptTokens = int64Ptr(40)
			row.CompletionTokens = int64Ptr(20)
		case i < 75:
			row.HTTPStatus = intPtr(200)
			row.ClientStatus = schema.ClientStatusOK
			row.SawDone = true
			row.SawNonemptyText = true
			row.FinishReason = "stop"
			row.FirstTextNS = int64Ptr(schedNS + 500*schema.MSToNS)
			row.LastTextNS = int64Ptr(schedNS + 1500*schema.MSToNS)
			row.EndNS = int64Ptr(schedNS + 2001*schema.MSToNS)
			row.PromptTokens = int64Ptr(40)
			row.CompletionTokens = int64Ptr(20)
		case i < 80:
			row.HTTPStatus = intPtr(200)
			row.ClientStatus = schema.ClientStatusProtocolError
			row.SawNonemptyText = true
			row.SawTerminalError = true
			row.FirstTextNS = int64Ptr(schedNS + 200*schema.MSToNS)
			row.EndNS = int64Ptr(schedNS + 800*schema.MSToNS)
		default:
			row.HTTPStatus = intPtr(429)
			row.ClientStatus = schema.ClientStatusHTTPError
			row.ErrorCode = "queue_full"
			row.EndNS = int64Ptr(schedNS + 5*schema.MSToNS)
		}
		rows = append(rows, row)
	}

	resultsSHA := testResultsSHA(t, rows)
	schedSHA := testSHA("a")

	proj := schema.Projection{
		SchemaVersion:      schema.ProjectionSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ScheduleSHA256:     schedSHA,
		ExperimentID:       "spec-100",
		Split:              "fixture",
		MeasuredWindowMS:   20_000,
		DrainTimeoutMS:     5_000,
		MaxStartDelayMS:    20,
		Intervals:          []schema.Interval{{ID: "load", StartMS: 0, EndMS: 20_000}},
		Callers:            map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 2_000}},
		WarmupSHA256:       schema.WarmupDigest(nil),
		Requests:           projReqs,
	}
	manifest := schema.Manifest{
		ResultSchemaVersion: schema.ResultSchemaVersion,
		ScoringRuleVersion:  schema.ScoringRuleVersion,
		RunID:               "run-1",
		ExperimentID:        "spec-100",
		Split:               "fixture",
		ScheduleSHA256:      schedSHA,
		WarmupSHA256:        schema.WarmupDigest(nil),
		WarmupCompleted:     true,
		MaxWorkers:          8,
		PeakActiveWorkers:   4,
		MeasuredWindowMS:    20_000,
		DrainTimeoutMS:      5_000,
		MaxStartDelayMS:     20,
		ScheduledCount:      100,
		ResultCount:         100,
		ResultsSHA256:       resultsSHA,
	}

	report := Score(proj, manifest, rows, resultsSHA)
	if report.Integrity.Status != VerdictPass {
		t.Fatalf("integrity failed: %v", report.Integrity.Reasons)
	}
	if report.GeneratorValidity.Status != VerdictValid {
		t.Fatalf("generator invalid: %v", report.GeneratorValidity.Reasons)
	}
	if report.Acceptance.Status != VerdictInsufficientEvidence {
		t.Fatalf("expected insufficient_evidence for client-only run, got %+v", report.Acceptance)
	}

	got := report.Overall
	if got.OnTime != 65 || got.Late != 10 || got.Failed != 5 || got.Rejected429 != 20 {
		t.Fatalf("unexpected counts: %+v", got)
	}
	if math.Abs(got.OnTimeRate-0.65) > 1e-9 {
		t.Fatalf("on_time_rate=%.6f, want 0.65", got.OnTimeRate)
	}
	if math.Abs(got.GoodputRPS-3.25) > 1e-9 {
		t.Fatalf("goodput_rps=%.6f, want 3.25", got.GoodputRPS)
	}
	if got.Rejected429ByCode["queue_full"] != 20 {
		t.Fatalf("expected 20 queue_full rejections, got %+v", got.Rejected429ByCode)
	}
}

func TestScoreRowRulesAndBoundaries(t *testing.T) {
	schedSHA := testSHA("b")
	proj := schema.Projection{
		SchemaVersion:      schema.ProjectionSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ScheduleSHA256:     schedSHA,
		ExperimentID:       "fixtures",
		Split:              "fixture",
		MeasuredWindowMS:   2_000,
		DrainTimeoutMS:     1_000,
		MaxStartDelayMS:    10,
		Intervals: []schema.Interval{
			{ID: "i1", StartMS: 0, EndMS: 1_000},
			{ID: "i2", StartMS: 1_000, EndMS: 2_000},
		},
		Callers: map[string]schema.CallerSLO{
			"dev": {TTFTDeadlineMS: 100, E2EDeadlineMS: 500},
		},
		WarmupSHA256: schema.WarmupDigest(nil),
		Requests: []schema.ProjectionRequest{
			{ID: "exact", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Stream: true},
			{ID: "one_ns_late", Caller: "dev", IntervalID: "i1", ArrivalMS: 100, Stream: true},
			{ID: "json_ok", Caller: "dev", IntervalID: "i1", ArrivalMS: 200, Stream: false},
			{ID: "len_cap", Caller: "dev", IntervalID: "i1", ArrivalMS: 300, Stream: true},
			{ID: "len_broken", Caller: "dev", IntervalID: "i1", ArrivalMS: 400, Stream: true},
			{ID: "err_after_text", Caller: "dev", IntervalID: "i1", ArrivalMS: 500, Stream: true},
			{ID: "r429_rate", Caller: "dev", IntervalID: "i2", ArrivalMS: 1_000, Stream: true},
			{ID: "r429_quota", Caller: "dev", IntervalID: "i2", ArrivalMS: 1_050, Stream: true},
			{ID: "r503_queue", Caller: "dev", IntervalID: "i2", ArrivalMS: 1_100, Stream: true},
			{ID: "r503_store", Caller: "dev", IntervalID: "i2", ArrivalMS: 1_150, Stream: true},
			{ID: "r503_unknown", Caller: "dev", IntervalID: "i2", ArrivalMS: 1_200, Stream: true},
			{ID: "retry_once", Caller: "dev", IntervalID: "i1", ArrivalMS: 900, Stream: true},
			{ID: "timeout", Caller: "dev", IntervalID: "i2", ArrivalMS: 1_300, Stream: true},
			{ID: "canceled", Caller: "dev", IntervalID: "i2", ArrivalMS: 1_400, Stream: true},
			{ID: "missed", Caller: "dev", IntervalID: "i2", ArrivalMS: 1_500, Stream: true},
		},
	}

	started := func(id, iv string, arrivalMS int64, stream bool) schema.ResultRow {
		s := arrivalMS * schema.MSToNS
		return schema.ResultRow{
			RunID: "r-fix", ID: id, Caller: "dev", IntervalID: iv, Stream: stream,
			ScheduledNS: s, DispatchNS: int64Ptr(s), ActualStartNS: int64Ptr(s), StartLagNS: int64Ptr(0),
		}
	}

	rows := []schema.ResultRow{
		func() schema.ResultRow {
			r := started("exact", "i1", 0, true)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), schema.ClientStatusOK, true, true, "stop"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(100*schema.MSToNS), int64Ptr(400*schema.MSToNS), int64Ptr(500*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("one_ns_late", "i1", 100, true)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), schema.ClientStatusOK, true, true, "stop"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(200*schema.MSToNS+1), int64Ptr(250*schema.MSToNS), int64Ptr(300*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("json_ok", "i1", 200, false)
			r.HTTPStatus, r.ClientStatus, r.SawNonemptyText, r.FinishReason = intPtr(200), schema.ClientStatusOK, true, "stop"
			r.EndNS = int64Ptr(700 * schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("len_cap", "i1", 300, true)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), schema.ClientStatusOK, true, true, "length"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(350*schema.MSToNS), int64Ptr(390*schema.MSToNS), int64Ptr(400*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("len_broken", "i1", 400, true)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), schema.ClientStatusProtocolError, false, true, "length"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(450*schema.MSToNS), int64Ptr(490*schema.MSToNS), int64Ptr(500*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("err_after_text", "i1", 500, true)
			r.HTTPStatus, r.ClientStatus, r.SawNonemptyText, r.SawTerminalError = intPtr(200), schema.ClientStatusProtocolError, true, true
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(520*schema.MSToNS), int64Ptr(570*schema.MSToNS), int64Ptr(580*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("r429_rate", "i2", 1_000, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(429), schema.ClientStatusHTTPError, "rate_limit_exceeded", int64Ptr(1_005*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("r429_quota", "i2", 1_050, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(429), schema.ClientStatusHTTPError, "token_quota_exceeded", int64Ptr(1_055*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("r503_queue", "i2", 1_100, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(503), schema.ClientStatusHTTPError, "queue_timeout", int64Ptr(1_200*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("r503_store", "i2", 1_150, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(503), schema.ClientStatusHTTPError, "admission_unavailable", int64Ptr(1_160*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("r503_unknown", "i2", 1_200, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(503), schema.ClientStatusHTTPError, "custom_503", int64Ptr(1_210*schema.MSToNS)
			return r
		}(),
		// Scheduled in i1, finishes in i2 after retry => still credited to i1, counted once.
		func() schema.ResultRow {
			r := started("retry_once", "i1", 900, true)
			r.Attempts = intPtr(2)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), schema.ClientStatusOK, true, true, "stop"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(990*schema.MSToNS), int64Ptr(1_200*schema.MSToNS), int64Ptr(1_250*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("timeout", "i2", 1_300, true)
			r.ClientStatus, r.EndNS = schema.ClientStatusTimeout, int64Ptr(3_000*schema.MSToNS)
			return r
		}(),
		func() schema.ResultRow {
			r := started("canceled", "i2", 1_400, true)
			r.ClientStatus, r.EndNS = schema.ClientStatusCanceled, int64Ptr(1_500*schema.MSToNS)
			return r
		}(),
		{
			RunID: "r-fix", ID: "missed", Caller: "dev", IntervalID: "i2", Stream: true,
			ScheduledNS: 1_500 * schema.MSToNS, ClientStatus: schema.ClientStatusMissedStart, MissedStartReason: schema.MissedStartWorkerExhausted,
		},
	}

	resultsSHA := testResultsSHA(t, rows)
	manifest := schema.Manifest{
		ResultSchemaVersion: schema.ResultSchemaVersion,
		ScoringRuleVersion:  schema.ScoringRuleVersion,
		RunID:               "r-fix",
		ExperimentID:        "fixtures",
		Split:               "fixture",
		ScheduleSHA256:      schedSHA,
		WarmupSHA256:        schema.WarmupDigest(nil),
		WarmupCompleted:     true,
		MaxWorkers:          4,
		PeakActiveWorkers:   2,
		MeasuredWindowMS:    2_000,
		DrainTimeoutMS:      1_000,
		MaxStartDelayMS:     10,
		ScheduledCount:      len(proj.Requests),
		ResultCount:         len(rows),
		ResultsSHA256:       resultsSHA,
	}

	report := Score(proj, manifest, rows, resultsSHA)
	if report.Integrity.Status != VerdictPass {
		t.Fatalf("integrity failed: %v", report.Integrity.Reasons)
	}
	if !report.HitKeyLimits {
		t.Fatalf("expected HitKeyLimits=true")
	}
	if report.GeneratorValidity.Status != VerdictInvalid {
		t.Fatalf("expected generator invalid due to missed start")
	}
	if report.Acceptance.Status != VerdictFail {
		t.Fatalf("expected acceptance fail")
	}

	got := report.Overall
	if got.OnTime != 3 || got.Late != 1 || got.LengthCapped != 1 || got.Failed != 2 {
		t.Fatalf("unexpected core counts: %+v", got)
	}
	if got.Rejected429 != 2 || got.Rejected503 != 3 || got.Timeout != 1 || got.Canceled != 1 || got.MissedStart != 1 {
		t.Fatalf("unexpected failure counts: %+v", got)
	}
	if got.Rejected503ByCategory["storage_unavailable"] != 1 || got.Rejected503ByCategory["queue_timeout"] != 1 || got.Rejected503ByCategory["unknown"] != 1 {
		t.Fatalf("unexpected 503 categories: %+v", got.Rejected503ByCategory)
	}
	if report.ByInterval["i1"].OnTime != 3 || report.ByInterval["i2"].OnTime != 0 {
		t.Fatalf("expected retry_once attributed to i1: i1=%+v i2=%+v", report.ByInterval["i1"], report.ByInterval["i2"])
	}
}

func TestScoreRejectsCorruptArtifactsAndMissingStartLag(t *testing.T) {
	schedSHA := testSHA("c")
	proj := schema.Projection{
		SchemaVersion:      schema.ProjectionSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ScheduleSHA256:     schedSHA,
		ExperimentID:       "e",
		Split:              "fixture",
		MeasuredWindowMS:   100,
		DrainTimeoutMS:     0,
		MaxStartDelayMS:    10,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 100}},
		Callers:            map[string]schema.CallerSLO{"dev": {E2EDeadlineMS: 500}},
		WarmupSHA256:       schema.WarmupDigest(nil),
		Requests:           []schema.ProjectionRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Stream: false}},
	}
	validRow := schema.ResultRow{
		RunID: "run-a", ID: "r1", Caller: "dev", IntervalID: "i1", Stream: false,
		ScheduledNS: 0, DispatchNS: int64Ptr(1), ActualStartNS: int64Ptr(2), EndNS: int64Ptr(10 * schema.MSToNS),
		HTTPStatus: intPtr(200), ClientStatus: schema.ClientStatusOK, SawNonemptyText: true, FinishReason: "stop",
	}
	makeManifest := func(rows []schema.ResultRow) (schema.Manifest, string) {
		sha := testResultsSHA(t, rows)
		return schema.Manifest{
			ResultSchemaVersion: schema.ResultSchemaVersion,
			ScoringRuleVersion:  schema.ScoringRuleVersion,
			RunID:               "run-a",
			ExperimentID:        "e",
			Split:               "fixture",
			ScheduleSHA256:      schedSHA,
			WarmupSHA256:        schema.WarmupDigest(nil),
			WarmupCompleted:     true,
			MaxWorkers:          2,
			PeakActiveWorkers:   1,
			MeasuredWindowMS:    100,
			DrainTimeoutMS:      0,
			MaxStartDelayMS:     10,
			ScheduledCount:      1,
			ResultCount:         len(rows),
			ResultsSHA256:       sha,
		}, sha
	}

	t.Run("missing start_lag_ns still invalidates generator delay", func(t *testing.T) {
		late := validRow
		late.ActualStartNS = int64Ptr(50 * schema.MSToNS)
		late.EndNS = int64Ptr(60 * schema.MSToNS)
		late.StartLagNS = nil
		m, sha := makeManifest([]schema.ResultRow{late})
		r := Score(proj, m, []schema.ResultRow{late}, sha)
		if r.Integrity.Status != VerdictPass {
			t.Fatalf("unexpected integrity fail: %v", r.Integrity.Reasons)
		}
		if r.GeneratorValidity.Status != VerdictInvalid {
			t.Fatalf("expected generator invalid when actual_start_ns exceeds max_start_delay_ms")
		}
	})

	t.Run("ok row ending after drain cutoff fails integrity", func(t *testing.T) {
		past := validRow
		past.EndNS = int64Ptr(200 * schema.MSToNS)
		m, sha := makeManifest([]schema.ResultRow{past})
		r := Score(proj, m, []schema.ResultRow{past}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for ok row past drain cutoff")
		}
	})

	t.Run("results digest mismatch fails integrity", func(t *testing.T) {
		m, _ := makeManifest([]schema.ResultRow{validRow})
		r := Score(proj, m, []schema.ResultRow{validRow}, testSHA("9"))
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for results_sha256 mismatch")
		}
	})

	t.Run("row run_id mismatch fails integrity", func(t *testing.T) {
		other := validRow
		other.RunID = "run-b"
		sha := testResultsSHA(t, []schema.ResultRow{other})
		m, _ := makeManifest([]schema.ResultRow{validRow})
		m.ResultsSHA256 = sha
		r := Score(proj, m, []schema.ResultRow{other}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for row run_id mismatch")
		}
	})

	t.Run("mismatched experiment metadata and worker bounds fail integrity", func(t *testing.T) {
		m, sha := makeManifest([]schema.ResultRow{validRow})
		m.ExperimentID = "other"
		m.PeakActiveWorkers = 99
		r := Score(proj, m, []schema.ResultRow{validRow}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail")
		}
	})

	t.Run("duplicate row id", func(t *testing.T) {
		rows := []schema.ResultRow{validRow, validRow}
		m, sha := makeManifest(rows)
		r := Score(proj, m, rows, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail")
		}
	})

	t.Run("missing row", func(t *testing.T) {
		m, sha := makeManifest(nil)
		r := Score(proj, m, nil, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail")
		}
	})

	t.Run("response_header_ns after first_text_ns fails integrity", func(t *testing.T) {
		streamProj := proj
		streamProj.Callers = map[string]schema.CallerSLO{"dev": {TTFTDeadlineMS: 100, E2EDeadlineMS: 500}}
		streamProj.Requests = []schema.ProjectionRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Stream: true}}
		bad := schema.ResultRow{
			RunID: "run-a", ID: "r1", Caller: "dev", IntervalID: "i1", Stream: true,
			ScheduledNS: 0, DispatchNS: int64Ptr(1), ActualStartNS: int64Ptr(2),
			ResponseHeaderNS: int64Ptr(6 * schema.MSToNS),
			FirstTextNS:      int64Ptr(5 * schema.MSToNS),
			LastTextNS:       int64Ptr(8 * schema.MSToNS),
			EndNS:            int64Ptr(10 * schema.MSToNS),
			HTTPStatus:       intPtr(200), ClientStatus: schema.ClientStatusOK,
			SawDone: true, SawNonemptyText: true, FinishReason: "stop",
		}
		m, sha := makeManifest([]schema.ResultRow{bad})
		r := Score(streamProj, m, []schema.ResultRow{bad}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for response_header_ns after first_text_ns")
		}
	})

	t.Run("wrote_request_ns before actual_start_ns fails integrity", func(t *testing.T) {
		bad := validRow
		bad.ActualStartNS = int64Ptr(5 * schema.MSToNS)
		bad.WroteRequestNS = int64Ptr(4 * schema.MSToNS)
		m, sha := makeManifest([]schema.ResultRow{bad})
		r := Score(proj, m, []schema.ResultRow{bad}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for wrote_request_ns before actual_start_ns")
		}
	})

	t.Run("missed_start with trace fields fails integrity", func(t *testing.T) {
		reused := true
		bad := schema.ResultRow{
			RunID: "run-a", ID: "r1", Caller: "dev", IntervalID: "i1", Stream: false,
			ScheduledNS: 0, ClientStatus: schema.ClientStatusMissedStart,
			ConnReused: &reused,
		}
		m, sha := makeManifest([]schema.ResultRow{bad})
		r := Score(proj, m, []schema.ResultRow{bad}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for missed_start carrying conn_reused")
		}
	})
}

func float64Ptr(v float64) *float64 { return &v }

func TestScoreV2SlicesTimingsPercentilesAndTokens(t *testing.T) {
	schedSHA := testSHA("7")
	proj := schema.Projection{
		SchemaVersion:      schema.ProjectionSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ScheduleSHA256:     schedSHA,
		ExperimentID:       "v2-features",
		Split:              "fixture",
		MeasuredWindowMS:   2_000,
		DrainTimeoutMS:     1_000,
		MaxStartDelayMS:    10,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 2_000}},
		Callers:            map[string]schema.CallerSLO{"dev": {E2EDeadlineMS: 500}},
		WarmupSHA256:       schema.WarmupDigest(nil),
		Requests: []schema.ProjectionRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Stream: false, Workload: "qa", PrefixID: "p1", PassageGroup: "g1"},
			{ID: "r2", Caller: "dev", IntervalID: "i1", ArrivalMS: 100, Stream: false, Workload: "qa", PrefixID: "p1"},
			{ID: "r3", Caller: "dev", IntervalID: "i1", ArrivalMS: 200, Stream: false, Workload: "sum"},
		},
	}
	rows := []schema.ResultRow{
		{
			RunID: "run-v2", ID: "r1", Caller: "dev", IntervalID: "i1", Stream: false,
			Workload: "qa", PrefixID: "p1", PassageGroup: "g1",
			ScheduledNS: 0, DispatchNS: int64Ptr(0), ActualStartNS: int64Ptr(0),
			EndNS: int64Ptr(100 * schema.MSToNS), HTTPStatus: intPtr(200),
			ClientStatus: schema.ClientStatusOK, SawNonemptyText: true, FinishReason: "stop",
			PromptTokens: int64Ptr(10), CompletionTokens: int64Ptr(20),
			Timings: &schema.Timings{
				PromptN: int64Ptr(10), CacheN: int64Ptr(4), PredictedN: int64Ptr(20),
				PromptMS: float64Ptr(12.5), PredictedMS: float64Ptr(50.0), PredictedPerSecond: float64Ptr(400.0),
			},
		},
		{
			RunID: "run-v2", ID: "r2", Caller: "dev", IntervalID: "i1", Stream: false,
			Workload: "qa", PrefixID: "p1",
			ScheduledNS: 100 * schema.MSToNS, DispatchNS: int64Ptr(100 * schema.MSToNS), ActualStartNS: int64Ptr(100 * schema.MSToNS),
			EndNS: int64Ptr(700 * schema.MSToNS), HTTPStatus: intPtr(200),
			ClientStatus: schema.ClientStatusOK, SawNonemptyText: true, FinishReason: "stop",
			PromptTokens: int64Ptr(10), CompletionTokens: int64Ptr(30),
			Timings: &schema.Timings{
				PromptN: int64Ptr(6), CacheN: int64Ptr(2), PredictedN: int64Ptr(30),
				PromptMS: float64Ptr(7.5), PredictedMS: float64Ptr(100.0), PredictedPerSecond: float64Ptr(300.0),
			},
		},
		{
			RunID: "run-v2", ID: "r3", Caller: "dev", IntervalID: "i1", Stream: false,
			Workload:    "sum",
			ScheduledNS: 200 * schema.MSToNS, DispatchNS: int64Ptr(200 * schema.MSToNS), ActualStartNS: int64Ptr(200 * schema.MSToNS),
			EndNS: int64Ptr(400 * schema.MSToNS), HTTPStatus: intPtr(200),
			ClientStatus: schema.ClientStatusOK, SawNonemptyText: true, FinishReason: "length",
			PromptTokens: int64Ptr(10), CompletionTokens: int64Ptr(50),
		},
	}

	sha := testResultsSHA(t, rows)
	manifest := schema.Manifest{
		ResultSchemaVersion: schema.ResultSchemaVersion,
		ScoringRuleVersion:  schema.ScoringRuleVersion,
		RunID:               "run-v2",
		ExperimentID:        "v2-features",
		Split:               "fixture",
		ScheduleSHA256:      schedSHA,
		WarmupSHA256:        schema.WarmupDigest(nil),
		WarmupCompleted:     true,
		MaxWorkers:          2,
		PeakActiveWorkers:   1,
		MeasuredWindowMS:    2_000,
		DrainTimeoutMS:      1_000,
		MaxStartDelayMS:     10,
		ScheduledCount:      3,
		ResultCount:         3,
		ResultsSHA256:       sha,
	}

	report := Score(proj, manifest, rows, sha)
	if report.Integrity.Status != VerdictPass {
		t.Fatalf("integrity failed: %v", report.Integrity.Reasons)
	}
	if report.Overall.LengthCappedTokens != 50 {
		t.Fatalf("LengthCappedTokens=%d, want 50", report.Overall.LengthCappedTokens)
	}
	if math.Abs(report.Overall.CompleteCompletionTPS-25.0) > 1e-9 {
		t.Fatalf("CompleteCompletionTPS=%v, want 25.0", report.Overall.CompleteCompletionTPS)
	}
	if math.Abs(report.Overall.KnownCompletionTPS-50.0) > 1e-9 {
		t.Fatalf("KnownCompletionTPS=%v, want 50.0", report.Overall.KnownCompletionTPS)
	}
	if report.Overall.Timings == nil || report.Overall.Timings.SampleCount != 2 {
		t.Fatalf("unexpected Timings: %+v", report.Overall.Timings)
	}
	tm := report.Overall.Timings
	if tm.PromptN != 16 || tm.CacheN != 6 || tm.PredictedN != 50 || math.Abs(tm.PromptMS-20.0) > 1e-9 || math.Abs(tm.PredictedMS-150.0) > 1e-9 || math.Abs(tm.PredictedPerSecond-350.0) > 1e-9 {
		t.Fatalf("unexpected aggregated Timings: %+v", tm)
	}
	if len(report.ByWorkload) != 2 || report.ByWorkload["qa"].Scheduled != 2 || report.ByWorkload["sum"].LengthCapped != 1 {
		t.Fatalf("unexpected ByWorkload: %+v", report.ByWorkload)
	}
	if len(report.ByPrefixID) != 1 || report.ByPrefixID["p1"].Scheduled != 2 {
		t.Fatalf("unexpected ByPrefixID: %+v", report.ByPrefixID)
	}
	if len(report.ByPassageGroup) != 1 || report.ByPassageGroup["g1"].Scheduled != 1 {
		t.Fatalf("unexpected ByPassageGroup: %+v", report.ByPassageGroup)
	}

	samples := make([]int64, 100)
	for i := range samples {
		samples[i] = int64(i+1) * schema.MSToNS
	}
	stats := computeLatencyStats(samples)
	if stats.P90MS != 90 || stats.P95MS != 95 || stats.P99MS != 99 || stats.MaxMS != 100 {
		t.Fatalf("unexpected percentiles: %+v", stats)
	}
}

func TestScoreRejectsContradictoryWarmupResultsAndNumericOverflow(t *testing.T) {
	schedSHA := testSHA("d")
	warmupSHA := testSHA("e")
	baseProj := schema.Projection{
		SchemaVersion:      schema.ProjectionSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ScheduleSHA256:     schedSHA,
		ExperimentID:       "warmup-numeric",
		Split:              "fixture",
		MeasuredWindowMS:   1_000,
		DrainTimeoutMS:     500,
		MaxStartDelayMS:    10,
		Intervals:          []schema.Interval{{ID: "i1", StartMS: 0, EndMS: 1_000}},
		Callers:            map[string]schema.CallerSLO{"dev": {E2EDeadlineMS: 500}},
		WarmupCount:        2,
		WarmupSHA256:       warmupSHA,
		Requests: []schema.ProjectionRequest{
			{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Stream: false},
			{ID: "r2", Caller: "dev", IntervalID: "i1", ArrivalMS: 100, Stream: false},
		},
	}
	baseRows := []schema.ResultRow{
		{
			RunID: "run-w", ID: "r1", Caller: "dev", IntervalID: "i1", Stream: false,
			ScheduledNS: 0, DispatchNS: int64Ptr(0), ActualStartNS: int64Ptr(0),
			EndNS: int64Ptr(10 * schema.MSToNS), HTTPStatus: intPtr(200),
			ClientStatus: schema.ClientStatusOK, SawNonemptyText: true, FinishReason: "stop",
		},
		{
			RunID: "run-w", ID: "r2", Caller: "dev", IntervalID: "i1", Stream: false,
			ScheduledNS: 100 * schema.MSToNS, DispatchNS: int64Ptr(100 * schema.MSToNS), ActualStartNS: int64Ptr(100 * schema.MSToNS),
			EndNS: int64Ptr(110 * schema.MSToNS), HTTPStatus: intPtr(200),
			ClientStatus: schema.ClientStatusOK, SawNonemptyText: true, FinishReason: "stop",
		},
	}
	makeManifest := func(rows []schema.ResultRow) (schema.Manifest, string) {
		sha := testResultsSHA(t, rows)
		return schema.Manifest{
			ResultSchemaVersion: schema.ResultSchemaVersion,
			ScoringRuleVersion:  schema.ScoringRuleVersion,
			RunID:               "run-w",
			ExperimentID:        "warmup-numeric",
			Split:               "fixture",
			ScheduleSHA256:      schedSHA,
			WarmupCount:         2,
			WarmupSHA256:        warmupSHA,
			WarmupCompleted:     true,
			WarmupResults: []schema.WarmupResult{
				{ID: "w1", Caller: "dev", HTTPStatus: intPtr(200), ClientStatus: schema.ClientStatusOK},
				{ID: "w2", Caller: "dev", HTTPStatus: intPtr(200), ClientStatus: schema.ClientStatusOK},
			},
			MaxWorkers:        2,
			PeakActiveWorkers: 1,
			MeasuredWindowMS:  1_000,
			DrainTimeoutMS:    500,
			MaxStartDelayMS:   10,
			ScheduledCount:    len(rows),
			ResultCount:       len(rows),
			ResultsSHA256:     sha,
		}, sha
	}

	t.Run("valid completed warmup results pass integrity", func(t *testing.T) {
		m, sha := makeManifest(baseRows)
		r := Score(baseProj, m, baseRows, sha)
		if r.Integrity.Status != VerdictPass {
			t.Fatalf("expected integrity pass, got %v", r.Integrity.Reasons)
		}
	})

	t.Run("partial warmup results allowed when warmup_completed is false", func(t *testing.T) {
		m, sha := makeManifest(baseRows)
		m.WarmupCompleted = false
		m.WarmupResults = []schema.WarmupResult{
			{ID: "w1", Caller: "dev", HTTPStatus: intPtr(503), ClientStatus: schema.ClientStatusHTTPError},
		}
		r := Score(baseProj, m, baseRows, sha)
		if r.Integrity.Status != VerdictPass {
			t.Fatalf("expected integrity pass for partial failed warmup, got %v", r.Integrity.Reasons)
		}
		if r.GeneratorValidity.Status != VerdictInvalid {
			t.Fatalf("expected generator invalid when warmup did not complete")
		}
	})

	t.Run("http 503 with warmup_completed true fails integrity", func(t *testing.T) {
		m, sha := makeManifest(baseRows)
		m.WarmupResults[1] = schema.WarmupResult{
			ID: "w2", Caller: "dev", HTTPStatus: intPtr(503), ClientStatus: schema.ClientStatusHTTPError,
		}
		r := Score(baseProj, m, baseRows, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for HTTP 503 with warmup_completed=true")
		}
	})

	t.Run("wrong warmup count with warmup_completed true fails integrity", func(t *testing.T) {
		m, sha := makeManifest(baseRows)
		m.WarmupResults = m.WarmupResults[:1]
		r := Score(baseProj, m, baseRows, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for wrong warmup_results count")
		}
	})

	t.Run("duplicate warmup ids fail integrity", func(t *testing.T) {
		m, sha := makeManifest(baseRows)
		m.WarmupResults[1].ID = "w1"
		r := Score(baseProj, m, baseRows, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for duplicate warmup ids")
		}
	})

	t.Run("int64 overflow in token totals fails integrity", func(t *testing.T) {
		rows := []schema.ResultRow{baseRows[0], baseRows[1]}
		rows[0].PromptTokens = int64Ptr(math.MaxInt64)
		rows[1].PromptTokens = int64Ptr(1)
		m, sha := makeManifest(rows)
		r := Score(baseProj, m, rows, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for prompt_tokens overflow")
		}
	})

	t.Run("int64 overflow in timings.prompt_n fails integrity", func(t *testing.T) {
		rows := []schema.ResultRow{baseRows[0], baseRows[1]}
		rows[0].Timings = &schema.Timings{PromptN: int64Ptr(math.MaxInt64)}
		rows[1].Timings = &schema.Timings{PromptN: int64Ptr(1)}
		m, sha := makeManifest(rows)
		r := Score(baseProj, m, rows, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for timings.prompt_n overflow")
		}
	})

	t.Run("non-finite float in timings fails integrity", func(t *testing.T) {
		rows := []schema.ResultRow{baseRows[0], baseRows[1]}
		rows[0].Timings = &schema.Timings{PromptMS: float64Ptr(math.MaxFloat64)}
		rows[1].Timings = &schema.Timings{PromptMS: float64Ptr(math.MaxFloat64)}
		m, sha := makeManifest(rows)
		r := Score(baseProj, m, rows, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for overflowing timings.prompt_ms")
		}
	})

	t.Run("nan and inf in timings fail row validation", func(t *testing.T) {
		nanVal := math.NaN()
		infVal := math.Inf(1)
		reasons := validateRowConsistency("run-w", 1_500*schema.MSToNS, schema.ResultRow{
			RunID: "run-w", ID: "r1", Caller: "dev", IntervalID: "i1", Stream: false,
			ScheduledNS: 0, DispatchNS: int64Ptr(0), ActualStartNS: int64Ptr(0),
			EndNS: int64Ptr(10 * schema.MSToNS), HTTPStatus: intPtr(200),
			ClientStatus: schema.ClientStatusOK,
			Timings:      &schema.Timings{PromptMS: &nanVal, PredictedMS: &infVal},
		}, baseProj.Requests[0])
		if len(reasons) < 2 {
			t.Fatalf("expected NaN and Inf validation errors, got %v", reasons)
		}
	})
}
