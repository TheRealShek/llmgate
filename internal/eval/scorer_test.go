package eval

import (
	"fmt"
	"math"
	"strings"
	"testing"
)

func intPtr(v int) *int       { return &v }
func int64Ptr(v int64) *int64 { return &v }

func testSHA(ch string) string { return strings.Repeat(ch, 64) }

func testResultsSHA(t *testing.T, rows []ResultRow) string {
	t.Helper()
	data, err := MarshalJSONL(rows)
	if err != nil {
		t.Fatalf("MarshalJSONL: %v", err)
	}
	return SHA256Hex(data)
}

func TestScoreSpecHundredRequestExample(t *testing.T) {
	// 100 requests over 20s: 65 on-time, 10 late, 5 broken streams, 20 rejected => 65% on-time, 3.25 goodput.
	var projReqs []ProjectionRequest
	var rows []ResultRow
	for i := range 100 {
		id := fmt.Sprintf("r-%03d", i)
		arrivalMS := int64(i * 200)
		projReqs = append(projReqs, ProjectionRequest{
			ID: id, Caller: "dev", IntervalID: "load", ArrivalMS: arrivalMS, Stream: true,
		})

		schedNS := arrivalMS * msToNS
		row := ResultRow{
			RunID: "run-1", ID: id, Caller: "dev", IntervalID: "load", Stream: true,
			ScheduledNS:   schedNS,
			DispatchNS:    int64Ptr(schedNS + msToNS),
			ActualStartNS: int64Ptr(schedNS + msToNS),
			StartLagNS:    int64Ptr(msToNS),
		}

		switch {
		case i < 65:
			row.HTTPStatus = intPtr(200)
			row.ClientStatus = ClientStatusOK
			row.SawDone = true
			row.SawNonemptyText = true
			row.FinishReason = "stop"
			row.FirstTextNS = int64Ptr(schedNS + 500*msToNS)
			row.LastTextNS = int64Ptr(schedNS + 900*msToNS)
			row.EndNS = int64Ptr(schedNS + 1000*msToNS)
			row.PromptTokens = int64Ptr(40)
			row.CompletionTokens = int64Ptr(20)
		case i < 75:
			row.HTTPStatus = intPtr(200)
			row.ClientStatus = ClientStatusOK
			row.SawDone = true
			row.SawNonemptyText = true
			row.FinishReason = "stop"
			row.FirstTextNS = int64Ptr(schedNS + 500*msToNS)
			row.LastTextNS = int64Ptr(schedNS + 1500*msToNS)
			row.EndNS = int64Ptr(schedNS + 2001*msToNS)
			row.PromptTokens = int64Ptr(40)
			row.CompletionTokens = int64Ptr(20)
		case i < 80:
			row.HTTPStatus = intPtr(200)
			row.ClientStatus = ClientStatusProtocolError
			row.SawNonemptyText = true
			row.SawTerminalError = true
			row.FirstTextNS = int64Ptr(schedNS + 200*msToNS)
			row.EndNS = int64Ptr(schedNS + 800*msToNS)
		default:
			row.HTTPStatus = intPtr(429)
			row.ClientStatus = ClientStatusHTTPError
			row.ErrorCode = "queue_full"
			row.EndNS = int64Ptr(schedNS + 5*msToNS)
		}
		rows = append(rows, row)
	}

	resultsSHA := testResultsSHA(t, rows)
	schedSHA := testSHA("a")

	proj := Projection{
		SchemaVersion:      ProjectionSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ScheduleSHA256:     schedSHA,
		ExperimentID:       "spec-100",
		Split:              "fixture",
		MeasuredWindowMS:   20_000,
		DrainTimeoutMS:     5_000,
		MaxStartDelayMS:    20,
		Intervals:          []Interval{{ID: "load", StartMS: 0, EndMS: 20_000}},
		Callers:            map[string]CallerSLO{"dev": {TTFTDeadlineMS: 500, E2EDeadlineMS: 2_000}},
		WarmupSHA256:       WarmupDigest(nil),
		Requests:           projReqs,
	}
	manifest := Manifest{
		ResultSchemaVersion: ResultSchemaVersion,
		ScoringRuleVersion:  ScoringRuleVersion,
		RunID:               "run-1",
		ExperimentID:        "spec-100",
		Split:               "fixture",
		ScheduleSHA256:      schedSHA,
		WarmupSHA256:        WarmupDigest(nil),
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
	proj := Projection{
		SchemaVersion:      ProjectionSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ScheduleSHA256:     schedSHA,
		ExperimentID:       "fixtures",
		Split:              "fixture",
		MeasuredWindowMS:   2_000,
		DrainTimeoutMS:     1_000,
		MaxStartDelayMS:    10,
		Intervals: []Interval{
			{ID: "i1", StartMS: 0, EndMS: 1_000},
			{ID: "i2", StartMS: 1_000, EndMS: 2_000},
		},
		Callers: map[string]CallerSLO{
			"dev": {TTFTDeadlineMS: 100, E2EDeadlineMS: 500},
		},
		WarmupSHA256: WarmupDigest(nil),
		Requests: []ProjectionRequest{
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

	started := func(id, iv string, arrivalMS int64, stream bool) ResultRow {
		s := arrivalMS * msToNS
		return ResultRow{
			RunID: "r-fix", ID: id, Caller: "dev", IntervalID: iv, Stream: stream,
			ScheduledNS: s, DispatchNS: int64Ptr(s), ActualStartNS: int64Ptr(s), StartLagNS: int64Ptr(0),
		}
	}

	rows := []ResultRow{
		func() ResultRow {
			r := started("exact", "i1", 0, true)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), ClientStatusOK, true, true, "stop"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(100*msToNS), int64Ptr(400*msToNS), int64Ptr(500*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("one_ns_late", "i1", 100, true)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), ClientStatusOK, true, true, "stop"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(200*msToNS+1), int64Ptr(250*msToNS), int64Ptr(300*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("json_ok", "i1", 200, false)
			r.HTTPStatus, r.ClientStatus, r.SawNonemptyText, r.FinishReason = intPtr(200), ClientStatusOK, true, "stop"
			r.EndNS = int64Ptr(700 * msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("len_cap", "i1", 300, true)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), ClientStatusOK, true, true, "length"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(350*msToNS), int64Ptr(390*msToNS), int64Ptr(400*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("len_broken", "i1", 400, true)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), ClientStatusProtocolError, false, true, "length"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(450*msToNS), int64Ptr(490*msToNS), int64Ptr(500*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("err_after_text", "i1", 500, true)
			r.HTTPStatus, r.ClientStatus, r.SawNonemptyText, r.SawTerminalError = intPtr(200), ClientStatusProtocolError, true, true
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(520*msToNS), int64Ptr(570*msToNS), int64Ptr(580*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("r429_rate", "i2", 1_000, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(429), ClientStatusHTTPError, "rate_limit_exceeded", int64Ptr(1_005*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("r429_quota", "i2", 1_050, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(429), ClientStatusHTTPError, "token_quota_exceeded", int64Ptr(1_055*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("r503_queue", "i2", 1_100, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(503), ClientStatusHTTPError, "queue_timeout", int64Ptr(1_200*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("r503_store", "i2", 1_150, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(503), ClientStatusHTTPError, "admission_unavailable", int64Ptr(1_160*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("r503_unknown", "i2", 1_200, true)
			r.HTTPStatus, r.ClientStatus, r.ErrorCode, r.EndNS = intPtr(503), ClientStatusHTTPError, "custom_503", int64Ptr(1_210*msToNS)
			return r
		}(),
		// Scheduled in i1, finishes in i2 after retry => still credited to i1, counted once.
		func() ResultRow {
			r := started("retry_once", "i1", 900, true)
			r.Attempts = intPtr(2)
			r.HTTPStatus, r.ClientStatus, r.SawDone, r.SawNonemptyText, r.FinishReason = intPtr(200), ClientStatusOK, true, true, "stop"
			r.FirstTextNS, r.LastTextNS, r.EndNS = int64Ptr(990*msToNS), int64Ptr(1_200*msToNS), int64Ptr(1_250*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("timeout", "i2", 1_300, true)
			r.ClientStatus, r.EndNS = ClientStatusTimeout, int64Ptr(3_000*msToNS)
			return r
		}(),
		func() ResultRow {
			r := started("canceled", "i2", 1_400, true)
			r.ClientStatus, r.EndNS = ClientStatusCanceled, int64Ptr(1_500*msToNS)
			return r
		}(),
		{
			RunID: "r-fix", ID: "missed", Caller: "dev", IntervalID: "i2", Stream: true,
			ScheduledNS: 1_500 * msToNS, ClientStatus: ClientStatusMissedStart, MissedStartReason: MissedStartWorkerExhausted,
		},
	}

	resultsSHA := testResultsSHA(t, rows)
	manifest := Manifest{
		ResultSchemaVersion: ResultSchemaVersion,
		ScoringRuleVersion:  ScoringRuleVersion,
		RunID:               "r-fix",
		ExperimentID:        "fixtures",
		Split:               "fixture",
		ScheduleSHA256:      schedSHA,
		WarmupSHA256:        WarmupDigest(nil),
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
	proj := Projection{
		SchemaVersion:      ProjectionSchemaVersion,
		ScoringRuleVersion: ScoringRuleVersion,
		ScheduleSHA256:     schedSHA,
		ExperimentID:       "e",
		Split:              "fixture",
		MeasuredWindowMS:   100,
		DrainTimeoutMS:     0,
		MaxStartDelayMS:    10,
		Intervals:          []Interval{{ID: "i1", StartMS: 0, EndMS: 100}},
		Callers:            map[string]CallerSLO{"dev": {E2EDeadlineMS: 500}},
		WarmupSHA256:       WarmupDigest(nil),
		Requests:           []ProjectionRequest{{ID: "r1", Caller: "dev", IntervalID: "i1", ArrivalMS: 0, Stream: false}},
	}
	validRow := ResultRow{
		RunID: "run-a", ID: "r1", Caller: "dev", IntervalID: "i1", Stream: false,
		ScheduledNS: 0, DispatchNS: int64Ptr(1), ActualStartNS: int64Ptr(2), EndNS: int64Ptr(10 * msToNS),
		HTTPStatus: intPtr(200), ClientStatus: ClientStatusOK, SawNonemptyText: true, FinishReason: "stop",
	}
	makeManifest := func(rows []ResultRow) (Manifest, string) {
		sha := testResultsSHA(t, rows)
		return Manifest{
			ResultSchemaVersion: ResultSchemaVersion,
			ScoringRuleVersion:  ScoringRuleVersion,
			RunID:               "run-a",
			ExperimentID:        "e",
			Split:               "fixture",
			ScheduleSHA256:      schedSHA,
			WarmupSHA256:        WarmupDigest(nil),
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
		late.ActualStartNS = int64Ptr(50 * msToNS)
		late.EndNS = int64Ptr(60 * msToNS)
		late.StartLagNS = nil
		m, sha := makeManifest([]ResultRow{late})
		r := Score(proj, m, []ResultRow{late}, sha)
		if r.Integrity.Status != VerdictPass {
			t.Fatalf("unexpected integrity fail: %v", r.Integrity.Reasons)
		}
		if r.GeneratorValidity.Status != VerdictInvalid {
			t.Fatalf("expected generator invalid when actual_start_ns exceeds max_start_delay_ms")
		}
	})

	t.Run("ok row ending after drain cutoff fails integrity", func(t *testing.T) {
		past := validRow
		past.EndNS = int64Ptr(200 * msToNS)
		m, sha := makeManifest([]ResultRow{past})
		r := Score(proj, m, []ResultRow{past}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for ok row past drain cutoff")
		}
	})

	t.Run("results digest mismatch fails integrity", func(t *testing.T) {
		m, _ := makeManifest([]ResultRow{validRow})
		r := Score(proj, m, []ResultRow{validRow}, testSHA("9"))
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for results_sha256 mismatch")
		}
	})

	t.Run("row run_id mismatch fails integrity", func(t *testing.T) {
		other := validRow
		other.RunID = "run-b"
		sha := testResultsSHA(t, []ResultRow{other})
		m, _ := makeManifest([]ResultRow{validRow})
		m.ResultsSHA256 = sha
		r := Score(proj, m, []ResultRow{other}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail for row run_id mismatch")
		}
	})

	t.Run("mismatched experiment metadata and worker bounds fail integrity", func(t *testing.T) {
		m, sha := makeManifest([]ResultRow{validRow})
		m.ExperimentID = "other"
		m.PeakActiveWorkers = 99
		r := Score(proj, m, []ResultRow{validRow}, sha)
		if r.Integrity.Status != VerdictFail {
			t.Fatalf("expected integrity fail")
		}
	})

	t.Run("duplicate row id", func(t *testing.T) {
		rows := []ResultRow{validRow, validRow}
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
}
