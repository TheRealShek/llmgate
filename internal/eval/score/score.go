package score

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/therealshek/llmgate/internal/eval/schema"
)

const (
	// VerdictPass means the check passed with required evidence.
	VerdictPass = "pass"
	// VerdictFail means the check failed.
	VerdictFail = "fail"
	// VerdictValid means the load generator stayed within its declared bounds.
	VerdictValid = "valid"
	// VerdictInvalid means generator limits were breached so capacity claims cannot stand.
	VerdictInvalid = "invalid"
	// VerdictInsufficientEvidence means client-only results lack required backend/recovery evidence.
	VerdictInsufficientEvidence = "insufficient_evidence"

	// OutcomeOnTime is a complete stop-terminated reply meeting every applicable deadline.
	OutcomeOnTime = "on_time"
	// OutcomeLate is a complete stop-terminated reply that missed at least one deadline.
	OutcomeLate = "late"
	// OutcomeLengthCapped is an intact HTTP 200 reply with finish_reason: length (excluded from goodput).
	OutcomeLengthCapped = "length_capped"
	// OutcomeFailed is an HTTP 200 reply with protocol error, terminal error, missing text, or bad finish reason.
	OutcomeFailed = "failed"
	// OutcomeRejected429 is an HTTP 429 rejection split by error.code.
	OutcomeRejected429 = "rejected_429"
	// OutcomeRejected503 is an HTTP 503 rejection split by error.code.
	OutcomeRejected503 = "rejected_503"
	// OutcomeOtherHTTPError is any non-200 HTTP response other than 429 or 503.
	OutcomeOtherHTTPError = "other_http_error"
	// OutcomeTimeout is a request cut off by a deadline before completing.
	OutcomeTimeout = "timeout"
	// OutcomeCanceled is a request canceled before completing.
	OutcomeCanceled = "canceled"
	// OutcomeMissedStart is a scheduled arrival never dispatched within generator bounds.
	OutcomeMissedStart = "missed_start"
)

// Verdict reports one independent pass/fail/insufficient decision and its reasons.
type Verdict struct {
	Status  string   `json:"status"`
	Reasons []string `json:"reasons,omitempty"`
}

// LatencyStats summarizes millisecond latencies derived from exact integer nanosecond samples.
type LatencyStats struct {
	Count    int     `json:"count"`
	MedianMS float64 `json:"median_ms"`
	P90MS    float64 `json:"p90_ms"`
	P95MS    float64 `json:"p95_ms"`
	P99MS    float64 `json:"p99_ms"`
	MaxMS    float64 `json:"max_ms"`
}

// TimingsSummary aggregates engine-reported timing fields across rows that included timings.
type TimingsSummary struct {
	SampleCount        int     `json:"sample_count"`
	PromptN            int64   `json:"prompt_n"`
	CacheN             int64   `json:"cache_n"`
	PredictedN         int64   `json:"predicted_n"`
	PromptMS           float64 `json:"prompt_ms"`
	PredictedMS        float64 `json:"predicted_ms"`
	PredictedPerSecond float64 `json:"predicted_per_second"`
	PredictedPPSCount  int     `json:"predicted_per_second_count,omitempty"`
}

// SummaryBucket holds exact outcome counts and timing distributions for one slice of requests.
type SummaryBucket struct {
	WindowSeconds          float64                 `json:"window_seconds"`
	Scheduled              int                     `json:"scheduled"`
	OnTime                 int                     `json:"on_time"`
	Late                   int                     `json:"late"`
	Complete               int                     `json:"complete"`
	LengthCapped           int                     `json:"length_capped"`
	Failed                 int                     `json:"failed"`
	Rejected429            int                     `json:"rejected_429"`
	Rejected503            int                     `json:"rejected_503"`
	OtherHTTPError         int                     `json:"other_http_error"`
	Timeout                int                     `json:"timeout"`
	Canceled               int                     `json:"canceled"`
	MissedStart            int                     `json:"missed_start"`
	OnTimeRate             float64                 `json:"on_time_rate"`
	GoodputRPS             float64                 `json:"goodput_rps"`
	CompletedRPS           float64                 `json:"completed_rps"`
	Rejected429ByCode      map[string]int          `json:"rejected_429_by_code,omitempty"`
	Rejected503ByCode      map[string]int          `json:"rejected_503_by_code,omitempty"`
	Rejected503ByCategory  map[string]int          `json:"rejected_503_by_category,omitempty"`
	MissedStartByReason    map[string]int          `json:"missed_start_by_reason,omitempty"`
	ErrorCodes             map[string]int          `json:"error_codes,omitempty"`
	KnownPromptTokens      int64                   `json:"known_prompt_tokens"`
	KnownCompletionTokens  int64                   `json:"known_completion_tokens"`
	LengthCappedTokens     int64                   `json:"length_capped_tokens"`
	UnknownUsageCount      int                     `json:"unknown_usage_count"`
	KnownCompletionTPS     float64                 `json:"known_completion_tps"`
	CompleteCompletionTPS  float64                 `json:"complete_completion_tps"`
	Timings                *TimingsSummary         `json:"timings,omitempty"`
	StartDelayMS           LatencyStats            `json:"start_delay_ms"`
	TTFTMS                 LatencyStats            `json:"ttft_ms"`
	E2EMS                  LatencyStats            `json:"e2e_ms"`
	MaxContentGapMS        LatencyStats            `json:"max_content_gap_ms"`
	RejectionLatencyByCode map[string]LatencyStats `json:"rejection_latency_by_code,omitempty"`
}

// Report contains the three independent verdicts and whole-run and sliced scores.
type Report struct {
	ScoringRuleVersion int                      `json:"scoring_rule_version"`
	RunID              string                   `json:"run_id"`
	ExperimentID       string                   `json:"experiment_id"`
	RepeatID           string                   `json:"repeat_id,omitempty"`
	Policy             string                   `json:"policy,omitempty"`
	ScheduleSHA256     string                   `json:"schedule_sha256"`
	HitKeyLimits       bool                     `json:"hit_key_limits"`
	Integrity          Verdict                  `json:"integrity"`
	GeneratorValidity  Verdict                  `json:"generator_validity"`
	Acceptance         Verdict                  `json:"acceptance"`
	Overall            SummaryBucket            `json:"overall"`
	ByCaller           map[string]SummaryBucket `json:"by_caller"`
	ByInterval         map[string]SummaryBucket `json:"by_interval"`
	ByWorkload         map[string]SummaryBucket `json:"by_workload,omitempty"`
	ByPrefixID         map[string]SummaryBucket `json:"by_prefix_id,omitempty"`
	ByPassageGroup     map[string]SummaryBucket `json:"by_passage_group,omitempty"`
}

// Score validates saved artifacts offline and computes the three independent verdicts.
func Score(proj schema.Projection, manifest schema.Manifest, rows []schema.ResultRow, resultsSHA256 string) Report {
	report := Report{
		ScoringRuleVersion: schema.ScoringRuleVersion,
		RunID:              manifest.RunID,
		ExperimentID:       proj.ExperimentID,
		RepeatID:           manifest.RepeatID,
		Policy:             manifest.Policy,
		ScheduleSHA256:     proj.ScheduleSHA256,
		ByCaller:           make(map[string]SummaryBucket, len(proj.Callers)),
		ByInterval:         make(map[string]SummaryBucket, len(proj.Intervals)),
	}

	// Check artifact integrity before trusting any derived counters.
	integrityReasons := validateArtifactIntegrity(proj, manifest, rows, resultsSHA256)
	if len(integrityReasons) > 0 {
		report.Integrity = Verdict{Status: VerdictFail, Reasons: integrityReasons}
		report.GeneratorValidity = Verdict{
			Status:  VerdictInvalid,
			Reasons: []string{"artifact integrity failed"},
		}
		report.Acceptance = Verdict{
			Status:  VerdictFail,
			Reasons: []string{"artifact integrity failed"},
		}
		return report
	}
	report.Integrity = Verdict{Status: VerdictPass}

	// Classify every scheduled row once and accumulate overall, caller, and interval buckets.
	expected := make(map[string]schema.ProjectionRequest, len(proj.Requests))
	for _, req := range proj.Requests {
		expected[req.ID] = req
	}

	windowSeconds := float64(proj.MeasuredWindowMS) / 1000.0
	overall := newAccumulator(windowSeconds)
	byCaller := make(map[string]*bucketAccumulator, len(proj.Callers))
	for caller := range proj.Callers {
		byCaller[caller] = newAccumulator(windowSeconds)
	}
	byInterval := make(map[string]*bucketAccumulator, len(proj.Intervals))
	for _, iv := range proj.Intervals {
		byInterval[iv.ID] = newAccumulator(float64(iv.EndMS-iv.StartMS) / 1000.0)
	}
	byWorkload := make(map[string]*bucketAccumulator)
	byPrefixID := make(map[string]*bucketAccumulator)
	byPassageGroup := make(map[string]*bucketAccumulator)

	maxStartDelayNS := proj.MaxStartDelayMS * schema.MSToNS
	var lateStarts int
	var missedStarts int

	for _, row := range rows {
		req := expected[row.ID]
		slo := proj.Callers[req.Caller]
		outcome := classifyRow(row, req, slo)

		if row.ClientStatus == schema.ClientStatusMissedStart {
			missedStarts++
		} else if row.ActualStartNS != nil && *row.ActualStartNS-row.ScheduledNS > maxStartDelayNS {
			lateStarts++
		}

		if row.HTTPStatus != nil && *row.HTTPStatus == 429 &&
			(row.ErrorCode == "rate_limit_exceeded" || row.ErrorCode == "token_quota_exceeded") {
			report.HitKeyLimits = true
		}

		overall.add(row, outcome)
		byCaller[req.Caller].add(row, outcome)
		byInterval[req.IntervalID].add(row, outcome)
		addLabeled(byWorkload, req.Workload, windowSeconds, row, outcome)
		addLabeled(byPrefixID, req.PrefixID, windowSeconds, row, outcome)
		addLabeled(byPassageGroup, req.PassageGroup, windowSeconds, row, outcome)
	}

	report.Overall = overall.finalize()
	for caller, acc := range byCaller {
		report.ByCaller[caller] = acc.finalize()
	}
	for id, acc := range byInterval {
		report.ByInterval[id] = acc.finalize()
	}
	report.ByWorkload = finalizeSliceMap(byWorkload)
	report.ByPrefixID = finalizeSliceMap(byPrefixID)
	report.ByPassageGroup = finalizeSliceMap(byPassageGroup)

	if len(overall.overflowReasons) > 0 {
		report.Integrity = Verdict{
			Status:  VerdictFail,
			Reasons: overall.overflowReasons,
		}
		report.GeneratorValidity = Verdict{
			Status:  VerdictInvalid,
			Reasons: []string{"artifact integrity failed"},
		}
		report.Acceptance = Verdict{
			Status:  VerdictFail,
			Reasons: []string{"artifact integrity failed"},
		}
		return report
	}
	if !verifyBucketTotal(report.Overall) {
		report.Integrity = Verdict{
			Status:  VerdictFail,
			Reasons: []string{"overall outcome totals do not equal scheduled request count"},
		}
		report.GeneratorValidity = Verdict{
			Status:  VerdictInvalid,
			Reasons: []string{"artifact integrity failed"},
		}
		report.Acceptance = Verdict{
			Status:  VerdictFail,
			Reasons: []string{"artifact integrity failed"},
		}
		return report
	}

	// Evaluate generator validity independently from backend acceptance.
	var genReasons []string
	if proj.WarmupCount > 0 && !manifest.WarmupCompleted {
		genReasons = append(genReasons, "warmup did not complete")
	}
	if manifest.ForcedTermination {
		genReasons = append(genReasons, "run was forcibly terminated")
	}
	if missedStarts > 0 {
		genReasons = append(genReasons, fmt.Sprintf("%d scheduled arrivals missed start", missedStarts))
	}
	if lateStarts > 0 {
		genReasons = append(genReasons, fmt.Sprintf("%d dispatched arrivals exceeded max_start_delay_ms=%d", lateStarts, proj.MaxStartDelayMS))
	}
	if len(genReasons) > 0 {
		report.GeneratorValidity = Verdict{Status: VerdictInvalid, Reasons: genReasons}
	} else {
		report.GeneratorValidity = Verdict{Status: VerdictValid}
	}

	// Evaluate experiment acceptance. Client-only runs cannot prove backend queue/recovery evidence.
	var failReasons []string
	if report.GeneratorValidity.Status == VerdictInvalid {
		failReasons = append(failReasons, "generator validity failed")
	}
	if report.HitKeyLimits {
		failReasons = append(failReasons, "key rate limit or token quota was hit during the run")
	}
	for _, caller := range slices.Sorted(maps.Keys(proj.Callers)) {
		minRate := proj.Callers[caller].MinOnTimeRate
		if minRate > 0 && report.ByCaller[caller].OnTimeRate < minRate {
			failReasons = append(failReasons, fmt.Sprintf("caller %q on_time_rate=%.4f below target=%.4f",
				caller, report.ByCaller[caller].OnTimeRate, minRate))
		}
	}

	if len(failReasons) > 0 {
		report.Acceptance = Verdict{Status: VerdictFail, Reasons: failReasons}
	} else {
		report.Acceptance = Verdict{
			Status: VerdictInsufficientEvidence,
			Reasons: []string{
				"client-only run lacks backend queue-depth, slot, and recovery evidence required for capacity acceptance",
			},
		}
	}

	return report
}

// FormatReportText renders a concise human-readable summary of a Report.
func FormatReportText(report Report) string {
	var b strings.Builder

	fmt.Fprintf(&b, "Run: %s (experiment=%s, schedule_sha256=%s)\n",
		report.RunID, report.ExperimentID, shortHash(report.ScheduleSHA256))
	fmt.Fprintf(&b, "Integrity: %s\n", formatVerdict(report.Integrity))
	fmt.Fprintf(&b, "Generator validity: %s\n", formatVerdict(report.GeneratorValidity))
	fmt.Fprintf(&b, "Acceptance: %s\n", formatVerdict(report.Acceptance))
	if report.Integrity.Status != VerdictPass {
		return b.String()
	}

	fmt.Fprintf(&b, "\nOverall (window=%.3fs, scheduled=%d):\n",
		report.Overall.WindowSeconds, report.Overall.Scheduled)
	writeBucket(&b, "  ", report.Overall)

	writeSliceSection(&b, "By caller", report.ByCaller)
	writeSliceSection(&b, "By interval", report.ByInterval)
	writeSliceSection(&b, "By workload", report.ByWorkload)
	writeSliceSection(&b, "By prefix_id", report.ByPrefixID)
	writeSliceSection(&b, "By passage_group", report.ByPassageGroup)

	return b.String()
}

// writeSliceSection prints each group in a stable order for comparisons.
func writeSliceSection(b *strings.Builder, title string, buckets map[string]SummaryBucket) {
	if len(buckets) == 0 {
		return
	}
	fmt.Fprintf(b, "\n%s:\n", title)
	for _, key := range slices.Sorted(maps.Keys(buckets)) {
		fmt.Fprintf(b, "  [%s]\n", key)
		writeBucket(b, "    ", buckets[key])
	}
}

// formatVerdict includes the reasons when a verdict needs explanation.
func formatVerdict(v Verdict) string {
	if len(v.Reasons) == 0 {
		return v.Status
	}
	return fmt.Sprintf("%s (%s)", v.Status, strings.Join(v.Reasons, "; "))
}

// shortHash abbreviates digests only for the text report.
func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

// writeBucket summarizes one group of arrivals, including missed starts and rejections.
func writeBucket(b *strings.Builder, indent string, s SummaryBucket) {
	fmt.Fprintf(b, "%son_time=%d (%.2f%%) goodput=%.3f/s late=%d length_capped=%d failed=%d\n",
		indent, s.OnTime, s.OnTimeRate*100, s.GoodputRPS, s.Late, s.LengthCapped, s.Failed)
	fmt.Fprintf(b, "%srejected_429=%d rejected_503=%d other_http=%d timeout=%d canceled=%d missed_start=%d\n",
		indent, s.Rejected429, s.Rejected503, s.OtherHTTPError, s.Timeout, s.Canceled, s.MissedStart)
	if s.TTFTMS.Count > 0 {
		fmt.Fprintf(b, "%sttft_ms: n=%d median=%.2f p90=%.2f p95=%.2f p99=%.2f max=%.2f\n",
			indent, s.TTFTMS.Count, s.TTFTMS.MedianMS, s.TTFTMS.P90MS, s.TTFTMS.P95MS, s.TTFTMS.P99MS, s.TTFTMS.MaxMS)
	}
	if s.E2EMS.Count > 0 {
		fmt.Fprintf(b, "%se2e_ms: n=%d median=%.2f p90=%.2f p95=%.2f p99=%.2f max=%.2f\n",
			indent, s.E2EMS.Count, s.E2EMS.MedianMS, s.E2EMS.P90MS, s.E2EMS.P95MS, s.E2EMS.P99MS, s.E2EMS.MaxMS)
	}
	if s.StartDelayMS.Count > 0 {
		fmt.Fprintf(b, "%sstart_delay_ms: n=%d median=%.2f p90=%.2f p95=%.2f p99=%.2f max=%.2f\n",
			indent, s.StartDelayMS.Count, s.StartDelayMS.MedianMS, s.StartDelayMS.P90MS, s.StartDelayMS.P95MS, s.StartDelayMS.P99MS, s.StartDelayMS.MaxMS)
	}
	if len(s.Rejected429ByCode) > 0 {
		fmt.Fprintf(b, "%s429_codes: %v\n", indent, s.Rejected429ByCode)
	}
	if len(s.Rejected503ByCode) > 0 {
		fmt.Fprintf(b, "%s503_codes: %v\n", indent, s.Rejected503ByCode)
	}
	if len(s.MissedStartByReason) > 0 {
		fmt.Fprintf(b, "%smissed_start_reasons: %v\n", indent, s.MissedStartByReason)
	}
	fmt.Fprintf(b, "%susage: prompt_tokens=%d completion_tokens=%d length_capped_tokens=%d unknown_usage=%d completion_tps=%.2f complete_tps=%.2f\n",
		indent, s.KnownPromptTokens, s.KnownCompletionTokens, s.LengthCappedTokens, s.UnknownUsageCount, s.KnownCompletionTPS, s.CompleteCompletionTPS)
	if s.Timings != nil {
		fmt.Fprintf(b, "%stimings: n=%d prompt_n=%d cache_n=%d predicted_n=%d prompt_ms=%.2f predicted_ms=%.2f predicted_tps=%.2f\n",
			indent, s.Timings.SampleCount, s.Timings.PromptN, s.Timings.CacheN, s.Timings.PredictedN, s.Timings.PromptMS, s.Timings.PredictedMS, s.Timings.PredictedPerSecond)
	}
}

// validateArtifactIntegrity verifies that the projection, manifest and rows describe the same run.
func validateArtifactIntegrity(proj schema.Projection, manifest schema.Manifest, rows []schema.ResultRow, resultsSHA256 string) []string {
	var reasons []string

	// Check versions and run identity before trusting the row data.
	if err := proj.Validate(); err != nil {
		return []string{fmt.Sprintf("invalid projection: %v", err)}
	}
	if manifest.ResultSchemaVersion != schema.ResultSchemaVersion {
		reasons = append(reasons, fmt.Sprintf("unsupported result_schema_version=%d", manifest.ResultSchemaVersion))
	}
	if manifest.ScoringRuleVersion != schema.ScoringRuleVersion {
		reasons = append(reasons, fmt.Sprintf("unsupported manifest scoring_rule_version=%d", manifest.ScoringRuleVersion))
	}
	if strings.TrimSpace(manifest.RunID) == "" {
		reasons = append(reasons, "manifest run_id is required")
	}
	if manifest.ExperimentID != proj.ExperimentID {
		reasons = append(reasons, "manifest experiment_id does not match projection")
	}
	if manifest.Split != proj.Split {
		reasons = append(reasons, "manifest split does not match projection")
	}
	if manifest.Seed != proj.Seed {
		reasons = append(reasons, "manifest seed does not match projection")
	}
	if !schema.IsValidSHA256(manifest.ScheduleSHA256) || manifest.ScheduleSHA256 != proj.ScheduleSHA256 {
		reasons = append(reasons, "manifest schedule_sha256 does not match projection")
	}
	if !schema.IsValidSHA256(manifest.ResultsSHA256) || !schema.IsValidSHA256(resultsSHA256) || manifest.ResultsSHA256 != resultsSHA256 {
		reasons = append(reasons, "manifest results_sha256 does not match results file")
	}
	if manifest.MeasuredWindowMS != proj.MeasuredWindowMS {
		reasons = append(reasons, "manifest measured_window_ms does not match projection")
	}
	if manifest.DrainTimeoutMS != proj.DrainTimeoutMS {
		reasons = append(reasons, "manifest drain_timeout_ms does not match projection")
	}
	if manifest.MaxStartDelayMS != proj.MaxStartDelayMS {
		reasons = append(reasons, "manifest max_start_delay_ms does not match projection")
	}
	if manifest.WarmupCount != proj.WarmupCount || !schema.IsValidSHA256(manifest.WarmupSHA256) || manifest.WarmupSHA256 != proj.WarmupSHA256 {
		reasons = append(reasons, "manifest warmup metadata does not match projection")
	}
	reasons = append(reasons, validateWarmupResults(manifest)...)
	if manifest.MaxWorkers <= 0 {
		reasons = append(reasons, "manifest max_workers must be positive")
	}
	if manifest.PeakActiveWorkers < 0 || manifest.PeakActiveWorkers > manifest.MaxWorkers {
		reasons = append(reasons, fmt.Sprintf("manifest peak_active_workers=%d outside [0, %d]", manifest.PeakActiveWorkers, manifest.MaxWorkers))
	}
	if manifest.ScheduledCount != len(proj.Requests) {
		reasons = append(reasons, fmt.Sprintf("manifest scheduled_count=%d does not match projection=%d",
			manifest.ScheduledCount, len(proj.Requests)))
	}
	if manifest.ResultCount != len(rows) {
		reasons = append(reasons, fmt.Sprintf("manifest result_count=%d does not match rows=%d",
			manifest.ResultCount, len(rows)))
	}

	// Match every result to one scheduled arrival.
	expected := make(map[string]schema.ProjectionRequest, len(proj.Requests))
	for _, req := range proj.Requests {
		expected[req.ID] = req
	}

	drainCutoffNS := (proj.MeasuredWindowMS + proj.DrainTimeoutMS) * schema.MSToNS
	seen := make(map[string]struct{}, len(rows))
	for i, row := range rows {
		if strings.TrimSpace(row.ID) == "" {
			reasons = append(reasons, fmt.Sprintf("row %d has empty id", i))
			continue
		}
		if _, dup := seen[row.ID]; dup {
			reasons = append(reasons, fmt.Sprintf("duplicate result id %q", row.ID))
			continue
		}
		seen[row.ID] = struct{}{}

		req, ok := expected[row.ID]
		if !ok {
			reasons = append(reasons, fmt.Sprintf("unexpected result id %q", row.ID))
			continue
		}

		reasons = append(reasons, validateRowConsistency(manifest.RunID, drainCutoffNS, row, req)...)
	}

	for _, req := range proj.Requests {
		if _, ok := seen[req.ID]; !ok {
			reasons = append(reasons, fmt.Sprintf("missing result for scheduled id %q", req.ID))
		}
	}

	return reasons
}

// validateRowConsistency checks one result against its scheduled request and the drain deadline.
func validateRowConsistency(manifestRunID string, drainCutoffNS int64, row schema.ResultRow, req schema.ProjectionRequest) []string {
	var reasons []string

	// Verify identity, run binding, labels, and status enum.
	if row.RunID != manifestRunID {
		reasons = append(reasons, fmt.Sprintf("row %q run_id=%q does not match manifest %q", row.ID, row.RunID, manifestRunID))
	}
	if row.Caller != req.Caller {
		reasons = append(reasons, fmt.Sprintf("row %q caller=%q does not match schedule %q", row.ID, row.Caller, req.Caller))
	}
	if row.IntervalID != req.IntervalID {
		reasons = append(reasons, fmt.Sprintf("row %q interval_id=%q does not match schedule %q", row.ID, row.IntervalID, req.IntervalID))
	}
	if row.Workload != req.Workload {
		reasons = append(reasons, fmt.Sprintf("row %q workload=%q does not match schedule %q", row.ID, row.Workload, req.Workload))
	}
	if row.PrefixID != req.PrefixID {
		reasons = append(reasons, fmt.Sprintf("row %q prefix_id=%q does not match schedule %q", row.ID, row.PrefixID, req.PrefixID))
	}
	if row.PassageGroup != req.PassageGroup {
		reasons = append(reasons, fmt.Sprintf("row %q passage_group=%q does not match schedule %q", row.ID, row.PassageGroup, req.PassageGroup))
	}
	if row.Stream != req.Stream {
		reasons = append(reasons, fmt.Sprintf("row %q stream=%t does not match schedule %t", row.ID, row.Stream, req.Stream))
	}
	if !isKnownClientStatus(row.ClientStatus) {
		reasons = append(reasons, fmt.Sprintf("row %q has unknown client_status=%q", row.ID, row.ClientStatus))
	}

	// Enforce status-specific required timestamps and monotonic ordering.
	expectedSchedNS := req.ArrivalMS * schema.MSToNS
	if row.ScheduledNS != expectedSchedNS {
		reasons = append(reasons, fmt.Sprintf("row %q scheduled_ns=%d does not match arrival_ms=%d", row.ID, row.ScheduledNS, req.ArrivalMS))
	}
	if row.ScheduledNS < 0 {
		reasons = append(reasons, fmt.Sprintf("row %q has negative scheduled_ns", row.ID))
	}

	if row.ClientStatus == schema.ClientStatusMissedStart {
		hasUnexpectedFields := row.DispatchNS != nil ||
			row.ActualStartNS != nil ||
			row.WroteRequestNS != nil ||
			row.ResponseHeaderNS != nil ||
			row.ConnReused != nil ||
			row.FirstTextNS != nil ||
			row.LastTextNS != nil ||
			row.EndNS != nil ||
			row.HTTPStatus != nil
		if hasUnexpectedFields {
			reasons = append(reasons, fmt.Sprintf("row %q missed_start must not carry dispatch/response fields", row.ID))
		}
	} else {
		if row.DispatchNS == nil || row.ActualStartNS == nil || row.EndNS == nil {
			reasons = append(reasons, fmt.Sprintf("row %q client_status=%q requires dispatch_ns, actual_start_ns, and end_ns", row.ID, row.ClientStatus))
		}
		if row.ClientStatus == schema.ClientStatusOK {
			if row.HTTPStatus == nil || *row.HTTPStatus != 200 {
				reasons = append(reasons, fmt.Sprintf("row %q ok status requires http_status=200", row.ID))
			}
			if row.EndNS != nil && *row.EndNS > drainCutoffNS {
				reasons = append(reasons, fmt.Sprintf("row %q ok end_ns=%d exceeds drain cutoff=%d", row.ID, *row.EndNS, drainCutoffNS))
			}
			if row.Stream && (row.FirstTextNS == nil || row.LastTextNS == nil) {
				reasons = append(reasons, fmt.Sprintf("row %q ok streaming row requires first_text_ns and last_text_ns", row.ID))
			}
		}
	}

	if row.DispatchNS != nil && *row.DispatchNS < row.ScheduledNS {
		reasons = append(reasons, fmt.Sprintf("row %q dispatch_ns before scheduled_ns", row.ID))
	}
	if row.ActualStartNS != nil {
		if *row.ActualStartNS < row.ScheduledNS {
			reasons = append(reasons, fmt.Sprintf("row %q actual_start_ns before scheduled_ns", row.ID))
		}
		if row.DispatchNS != nil && *row.ActualStartNS < *row.DispatchNS {
			reasons = append(reasons, fmt.Sprintf("row %q actual_start_ns before dispatch_ns", row.ID))
		}
		if row.StartLagNS != nil && *row.StartLagNS != *row.ActualStartNS-row.ScheduledNS {
			reasons = append(reasons, fmt.Sprintf("row %q start_lag_ns mismatch", row.ID))
		}
	}
	if row.WroteRequestNS != nil {
		if *row.WroteRequestNS < row.ScheduledNS {
			reasons = append(reasons, fmt.Sprintf("row %q wrote_request_ns before scheduled_ns", row.ID))
		}
		if row.ActualStartNS != nil && *row.WroteRequestNS < *row.ActualStartNS {
			reasons = append(reasons, fmt.Sprintf("row %q wrote_request_ns before actual_start_ns", row.ID))
		}
		if row.EndNS != nil && *row.WroteRequestNS > *row.EndNS {
			reasons = append(reasons, fmt.Sprintf("row %q wrote_request_ns after end_ns", row.ID))
		}
	}
	if row.ResponseHeaderNS != nil {
		if *row.ResponseHeaderNS < row.ScheduledNS {
			reasons = append(reasons, fmt.Sprintf("row %q response_header_ns before scheduled_ns", row.ID))
		}
		if row.ActualStartNS != nil && *row.ResponseHeaderNS < *row.ActualStartNS {
			reasons = append(reasons, fmt.Sprintf("row %q response_header_ns before actual_start_ns", row.ID))
		}
		if row.FirstTextNS != nil && *row.ResponseHeaderNS > *row.FirstTextNS {
			reasons = append(reasons, fmt.Sprintf("row %q response_header_ns after first_text_ns", row.ID))
		}
		if row.EndNS != nil && *row.ResponseHeaderNS > *row.EndNS {
			reasons = append(reasons, fmt.Sprintf("row %q response_header_ns after end_ns", row.ID))
		}
	}
	if row.EndNS != nil {
		if *row.EndNS < row.ScheduledNS {
			reasons = append(reasons, fmt.Sprintf("row %q end_ns before scheduled_ns", row.ID))
		}
		if row.ActualStartNS != nil && *row.EndNS < *row.ActualStartNS {
			reasons = append(reasons, fmt.Sprintf("row %q end_ns before actual_start_ns", row.ID))
		}
	}
	if row.FirstTextNS != nil {
		if !row.Stream {
			reasons = append(reasons, fmt.Sprintf("row %q non-streaming response must not set first_text_ns", row.ID))
		}
		if row.ActualStartNS != nil && *row.FirstTextNS < *row.ActualStartNS {
			reasons = append(reasons, fmt.Sprintf("row %q first_text_ns before actual_start_ns", row.ID))
		}
		if row.EndNS != nil && *row.FirstTextNS > *row.EndNS {
			reasons = append(reasons, fmt.Sprintf("row %q first_text_ns after end_ns", row.ID))
		}
	}
	if row.LastTextNS != nil {
		if row.FirstTextNS == nil || *row.LastTextNS < *row.FirstTextNS {
			reasons = append(reasons, fmt.Sprintf("row %q last_text_ns before first_text_ns", row.ID))
		}
		if row.EndNS != nil && *row.LastTextNS > *row.EndNS {
			reasons = append(reasons, fmt.Sprintf("row %q last_text_ns after end_ns", row.ID))
		}
	}

	// Verify non-negative token, timing, and byte counts.
	if row.PromptTokens != nil && *row.PromptTokens < 0 {
		reasons = append(reasons, fmt.Sprintf("row %q has negative prompt_tokens", row.ID))
	}
	if row.CompletionTokens != nil && *row.CompletionTokens < 0 {
		reasons = append(reasons, fmt.Sprintf("row %q has negative completion_tokens", row.ID))
	}
	if row.Timings != nil {
		if row.Timings.PromptN != nil && *row.Timings.PromptN < 0 {
			reasons = append(reasons, fmt.Sprintf("row %q has negative timings.prompt_n", row.ID))
		}
		if row.Timings.CacheN != nil && *row.Timings.CacheN < 0 {
			reasons = append(reasons, fmt.Sprintf("row %q has negative timings.cache_n", row.ID))
		}
		if row.Timings.PredictedN != nil && *row.Timings.PredictedN < 0 {
			reasons = append(reasons, fmt.Sprintf("row %q has negative timings.predicted_n", row.ID))
		}
		if row.Timings.PromptMS != nil && !isFiniteNonNegative(*row.Timings.PromptMS) {
			reasons = append(reasons, fmt.Sprintf("row %q has invalid timings.prompt_ms", row.ID))
		}
		if row.Timings.PredictedMS != nil && !isFiniteNonNegative(*row.Timings.PredictedMS) {
			reasons = append(reasons, fmt.Sprintf("row %q has invalid timings.predicted_ms", row.ID))
		}
		if row.Timings.PredictedPerSecond != nil && !isFiniteNonNegative(*row.Timings.PredictedPerSecond) {
			reasons = append(reasons, fmt.Sprintf("row %q has invalid timings.predicted_per_second", row.ID))
		}
	}
	if row.ResponseBytes < 0 {
		reasons = append(reasons, fmt.Sprintf("row %q has negative response_bytes", row.ID))
	}

	return reasons
}

// validateWarmupResults checks the pre-run requests separately from measured traffic.
func validateWarmupResults(manifest schema.Manifest) []string {
	var reasons []string

	// Check the declared warm-up outcome against the recorded count.
	if manifest.WarmupCompleted {
		if len(manifest.WarmupResults) != manifest.WarmupCount {
			reasons = append(reasons, fmt.Sprintf("manifest warmup_results count=%d does not match warmup_count=%d when warmup_completed=true",
				len(manifest.WarmupResults), manifest.WarmupCount))
		}
	} else if len(manifest.WarmupResults) > manifest.WarmupCount {
		reasons = append(reasons, fmt.Sprintf("manifest warmup_results count=%d exceeds warmup_count=%d",
			len(manifest.WarmupResults), manifest.WarmupCount))
	}

	// Validate each warm-up result independently of measured traffic.
	seen := make(map[string]struct{}, len(manifest.WarmupResults))
	for i, w := range manifest.WarmupResults {
		if strings.TrimSpace(w.ID) == "" {
			reasons = append(reasons, fmt.Sprintf("warmup_results[%d] has empty id", i))
			continue
		}
		if _, dup := seen[w.ID]; dup {
			reasons = append(reasons, fmt.Sprintf("duplicate warmup result id %q", w.ID))
			continue
		}
		seen[w.ID] = struct{}{}

		if !isKnownClientStatus(w.ClientStatus) {
			reasons = append(reasons, fmt.Sprintf("warmup result %q has unknown client_status=%q", w.ID, w.ClientStatus))
			continue
		}
		if manifest.WarmupCompleted {
			if w.ClientStatus != schema.ClientStatusOK {
				reasons = append(reasons, fmt.Sprintf("warmup result %q has non-ok client_status=%q with warmup_completed=true", w.ID, w.ClientStatus))
			}
			if w.HTTPStatus == nil || *w.HTTPStatus != 200 {
				reasons = append(reasons, fmt.Sprintf("warmup result %q requires http_status=200 with warmup_completed=true", w.ID))
			}
		}
	}

	return reasons
}

func isFiniteNonNegative(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}

// addNonNegativeInt64 rejects negative counts and sums that would overflow.
func addNonNegativeInt64(a, b int64) (int64, bool) {
	if a > math.MaxInt64-b {
		return 0, false
	}
	return a + b, true
}

// addFiniteFloat64 rejects invalid measurements and sums that cannot be represented.
func addFiniteFloat64(a, b float64) (float64, bool) {
	sum := a + b
	if math.IsNaN(sum) || math.IsInf(sum, 0) {
		return 0, false
	}
	return sum, true
}

// isKnownClientStatus limits scoring to outcomes defined by the result schema.
func isKnownClientStatus(status string) bool {
	switch status {
	case schema.ClientStatusOK,
		schema.ClientStatusHTTPError,
		schema.ClientStatusProtocolError,
		schema.ClientStatusTransportError,
		schema.ClientStatusTimeout,
		schema.ClientStatusCanceled,
		schema.ClientStatusMissedStart:
		return true
	default:
		return false
	}
}

// classifyRow assigns one mutually exclusive outcome matching the SPEC scoring table.
func classifyRow(row schema.ResultRow, req schema.ProjectionRequest, slo schema.CallerSLO) string {
	switch row.ClientStatus {
	case schema.ClientStatusMissedStart:
		return OutcomeMissedStart
	case schema.ClientStatusCanceled:
		return OutcomeCanceled
	case schema.ClientStatusTimeout:
		return OutcomeTimeout
	}

	if row.HTTPStatus != nil && *row.HTTPStatus != 200 {
		switch *row.HTTPStatus {
		case 429:
			return OutcomeRejected429
		case 503:
			return OutcomeRejected503
		default:
			return OutcomeOtherHTTPError
		}
	}

	if row.HTTPStatus == nil || row.ClientStatus != schema.ClientStatusOK {
		return OutcomeFailed
	}

	// Preserve broken responses even if finish_reason was length or text arrived before an error.
	if row.SawTerminalError || !row.SawNonemptyText || (req.Stream && !row.SawDone) {
		return OutcomeFailed
	}

	switch row.FinishReason {
	case "length":
		return OutcomeLengthCapped
	case "stop":
	default:
		return OutcomeFailed
	}

	if row.EndNS == nil {
		return OutcomeFailed
	}

	e2eDeadlineNS := slo.E2EDeadlineMS * schema.MSToNS
	if req.E2EDeadlineMS != nil {
		e2eDeadlineNS = *req.E2EDeadlineMS * schema.MSToNS
	}

	// Deadlines start at scheduled_ns and pass when elapsed <= deadline exactly.
	if *row.EndNS-row.ScheduledNS > e2eDeadlineNS {
		return OutcomeLate
	}

	if req.Stream {
		if row.FirstTextNS == nil {
			return OutcomeFailed
		}
		ttftDeadlineNS := slo.TTFTDeadlineMS * schema.MSToNS
		if req.TTFTDeadlineMS != nil {
			ttftDeadlineNS = *req.TTFTDeadlineMS * schema.MSToNS
		}
		if *row.FirstTextNS-row.ScheduledNS > ttftDeadlineNS {
			return OutcomeLate
		}
	}

	return OutcomeOnTime
}

// classify503Category groups known gateway errors and leaves unfamiliar codes visible.
func classify503Category(code string) string {
	switch code {
	case "queue_timeout":
		return "queue_timeout"
	case "no_backend":
		return "no_backend"
	case "token_quota_unavailable",
		"admission_unavailable",
		"rate_limit_unavailable",
		"accounting_storage_unavailable",
		"usage_unavailable",
		"authentication_unavailable":
		return "storage_unavailable"
	default:
		return "unknown"
	}
}

type bucketAccumulator struct {
	windowSeconds            float64
	bucket                   SummaryBucket
	completeCompletionTokens int64
	timings                  TimingsSummary
	predictedPPSSum          float64
	startDelayNS             []int64
	ttftNS                   []int64
	e2eNS                    []int64
	maxGapNS                 []int64
	rejectNS                 map[string][]int64
	overflowReasons          []string
}

// addLabeled creates an accumulator on the first observation of each label.
func addLabeled(dst map[string]*bucketAccumulator, label string, windowSeconds float64, row schema.ResultRow, outcome string) {
	if label == "" {
		return
	}
	acc, ok := dst[label]
	if !ok {
		acc = newAccumulator(windowSeconds)
		dst[label] = acc
	}
	acc.add(row, outcome)
}

// finalizeSliceMap converts the accumulated groups into report summaries.
func finalizeSliceMap(src map[string]*bucketAccumulator) map[string]SummaryBucket {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]SummaryBucket, len(src))
	for label, acc := range src {
		out[label] = acc.finalize()
	}
	return out
}

// newAccumulator prepares counters and latency samples for one measurement window.
func newAccumulator(windowSeconds float64) *bucketAccumulator {
	return &bucketAccumulator{
		windowSeconds: windowSeconds,
		bucket: SummaryBucket{
			WindowSeconds:          windowSeconds,
			Rejected429ByCode:      make(map[string]int),
			Rejected503ByCode:      make(map[string]int),
			Rejected503ByCategory:  make(map[string]int),
			MissedStartByReason:    make(map[string]int),
			ErrorCodes:             make(map[string]int),
			RejectionLatencyByCode: make(map[string]LatencyStats),
		},
		rejectNS: make(map[string][]int64),
	}
}

// add counts one scheduled request and records the measurements available for its outcome.
func (a *bucketAccumulator) add(row schema.ResultRow, outcome string) {
	a.bucket.Scheduled++

	code := row.ErrorCode
	if code == "" {
		code = "unknown"
	}

	if row.ActualStartNS != nil && row.ClientStatus != schema.ClientStatusMissedStart {
		a.startDelayNS = append(a.startDelayNS, *row.ActualStartNS-row.ScheduledNS)
	}

	// Count each arrival in exactly one outcome category.
	switch outcome {
	case OutcomeOnTime:
		a.bucket.OnTime++
	case OutcomeLate:
		a.bucket.Late++
	case OutcomeLengthCapped:
		a.bucket.LengthCapped++
	case OutcomeFailed:
		a.bucket.Failed++
		if row.ErrorCode != "" {
			a.bucket.ErrorCodes[row.ErrorCode]++
		}
	case OutcomeRejected429:
		a.bucket.Rejected429++
		a.bucket.Rejected429ByCode[code]++
		a.bucket.ErrorCodes[code]++
		if row.EndNS != nil {
			a.rejectNS[code] = append(a.rejectNS[code], *row.EndNS-row.ScheduledNS)
		}
	case OutcomeRejected503:
		a.bucket.Rejected503++
		a.bucket.Rejected503ByCode[code]++
		a.bucket.Rejected503ByCategory[classify503Category(row.ErrorCode)]++
		a.bucket.ErrorCodes[code]++
		if row.EndNS != nil {
			a.rejectNS[code] = append(a.rejectNS[code], *row.EndNS-row.ScheduledNS)
		}
	case OutcomeOtherHTTPError:
		a.bucket.OtherHTTPError++
		a.bucket.ErrorCodes[code]++
	case OutcomeTimeout:
		a.bucket.Timeout++
	case OutcomeCanceled:
		a.bucket.Canceled++
	case OutcomeMissedStart:
		a.bucket.MissedStart++
		reason := row.MissedStartReason
		if reason == "" {
			reason = "unknown"
		}
		a.bucket.MissedStartByReason[reason]++
	}

	// Only complete answers contribute to completed-request latency.
	if outcome == OutcomeOnTime || outcome == OutcomeLate {
		a.bucket.Complete++
		if row.CompletionTokens != nil {
			a.addInt64(&a.completeCompletionTokens, *row.CompletionTokens, row.ID, "complete_completion_tokens")
		}
		if row.EndNS != nil {
			a.e2eNS = append(a.e2eNS, *row.EndNS-row.ScheduledNS)
		}
		if row.Stream && row.FirstTextNS != nil {
			a.ttftNS = append(a.ttftNS, *row.FirstTextNS-row.ScheduledNS)
		}
		if row.Stream && row.MaxContentGapNS != nil {
			a.maxGapNS = append(a.maxGapNS, *row.MaxContentGapNS)
		}
	}

	if outcome == OutcomeLengthCapped && row.CompletionTokens != nil {
		a.addInt64(&a.bucket.LengthCappedTokens, *row.CompletionTokens, row.ID, "length_capped_tokens")
	}

	// Keep reported token counts even when the answer missed its deadline.
	if row.PromptTokens != nil {
		a.addInt64(&a.bucket.KnownPromptTokens, *row.PromptTokens, row.ID, "prompt_tokens")
	}
	if row.CompletionTokens != nil {
		a.addInt64(&a.bucket.KnownCompletionTokens, *row.CompletionTokens, row.ID, "completion_tokens")
	}
	if row.ClientStatus != schema.ClientStatusMissedStart && (row.PromptTokens == nil || row.CompletionTokens == nil) {
		a.bucket.UnknownUsageCount++
	}

	if row.Timings != nil {
		a.timings.SampleCount++
		if row.Timings.PromptN != nil {
			a.addInt64(&a.timings.PromptN, *row.Timings.PromptN, row.ID, "timings.prompt_n")
		}
		if row.Timings.CacheN != nil {
			a.addInt64(&a.timings.CacheN, *row.Timings.CacheN, row.ID, "timings.cache_n")
		}
		if row.Timings.PredictedN != nil {
			a.addInt64(&a.timings.PredictedN, *row.Timings.PredictedN, row.ID, "timings.predicted_n")
		}
		if row.Timings.PromptMS != nil {
			a.addFloat64(&a.timings.PromptMS, *row.Timings.PromptMS, row.ID, "timings.prompt_ms")
		}
		if row.Timings.PredictedMS != nil {
			a.addFloat64(&a.timings.PredictedMS, *row.Timings.PredictedMS, row.ID, "timings.predicted_ms")
		}
		if row.Timings.PredictedPerSecond != nil {
			a.addFloat64(&a.predictedPPSSum, *row.Timings.PredictedPerSecond, row.ID, "timings.predicted_per_second")
			a.timings.PredictedPPSCount++
		}
	}
}

// addInt64 records the row and field responsible for an invalid count.
func (a *bucketAccumulator) addInt64(dst *int64, delta int64, rowID, field string) {
	sum, ok := addNonNegativeInt64(*dst, delta)
	if !ok {
		a.overflowReasons = append(a.overflowReasons, fmt.Sprintf("row %q overflows %s total", rowID, field))
		return
	}
	*dst = sum
}

// addFloat64 records the row and field responsible for an invalid timing sum.
func (a *bucketAccumulator) addFloat64(dst *float64, delta float64, rowID, field string) {
	sum, ok := addFiniteFloat64(*dst, delta)
	if !ok {
		a.overflowReasons = append(a.overflowReasons, fmt.Sprintf("row %q produces non-finite %s total", rowID, field))
		return
	}
	*dst = sum
}

// finalize computes rates and latency distributions for the completed group.
func (a *bucketAccumulator) finalize() SummaryBucket {
	s := a.bucket

	// Use the scheduled workload and measurement window as denominators.
	if s.Scheduled > 0 {
		s.OnTimeRate = float64(s.OnTime) / float64(s.Scheduled)
	}
	if a.windowSeconds > 0 {
		s.GoodputRPS = float64(s.OnTime) / a.windowSeconds
		s.CompletedRPS = float64(s.Complete) / a.windowSeconds
		s.KnownCompletionTPS = float64(s.KnownCompletionTokens) / a.windowSeconds
		s.CompleteCompletionTPS = float64(a.completeCompletionTokens) / a.windowSeconds
	}
	if a.timings.SampleCount > 0 {
		t := a.timings
		if t.PredictedPPSCount > 0 {
			t.PredictedPerSecond = a.predictedPPSSum / float64(t.PredictedPPSCount)
		}
		s.Timings = &t
	}

	// Summarize each latency distribution independently.
	s.StartDelayMS = computeLatencyStats(a.startDelayNS)
	s.TTFTMS = computeLatencyStats(a.ttftNS)
	s.E2EMS = computeLatencyStats(a.e2eNS)
	s.MaxContentGapMS = computeLatencyStats(a.maxGapNS)

	for code, samples := range a.rejectNS {
		s.RejectionLatencyByCode[code] = computeLatencyStats(samples)
	}

	if len(s.Rejected429ByCode) == 0 {
		s.Rejected429ByCode = nil
	}
	if len(s.Rejected503ByCode) == 0 {
		s.Rejected503ByCode = nil
	}
	if len(s.Rejected503ByCategory) == 0 {
		s.Rejected503ByCategory = nil
	}
	if len(s.MissedStartByReason) == 0 {
		s.MissedStartByReason = nil
	}
	if len(s.ErrorCodes) == 0 {
		s.ErrorCodes = nil
	}
	if len(s.RejectionLatencyByCode) == 0 {
		s.RejectionLatencyByCode = nil
	}

	return s
}

// verifyBucketTotal checks that every scheduled request has exactly one outcome.
func verifyBucketTotal(s SummaryBucket) bool {
	total := s.OnTime + s.Late + s.LengthCapped + s.Failed +
		s.Rejected429 + s.Rejected503 + s.OtherHTTPError +
		s.Timeout + s.Canceled + s.MissedStart

	return total == s.Scheduled
}

// computeLatencyStats computes exact median, nearest-rank p90/p95/p99, and max from ns samples.
func computeLatencyStats(samples []int64) LatencyStats {
	n := len(samples)
	if n == 0 {
		return LatencyStats{}
	}

	sorted := slices.Clone(samples)
	slices.Sort(sorted)

	var medianNS float64
	if n%2 == 1 {
		medianNS = float64(sorted[n/2])
	} else {
		medianNS = float64(sorted[n/2-1]+sorted[n/2]) / 2.0
	}

	return LatencyStats{
		Count:    n,
		MedianMS: medianNS / float64(schema.MSToNS),
		P90MS:    float64(sorted[nearestRankIdx(n, 90)]) / float64(schema.MSToNS),
		P95MS:    float64(sorted[nearestRankIdx(n, 95)]) / float64(schema.MSToNS),
		P99MS:    float64(sorted[nearestRankIdx(n, 99)]) / float64(schema.MSToNS),
		MaxMS:    float64(sorted[n-1]) / float64(schema.MSToNS),
	}
}

// nearestRankIdx returns ceil((pct/100) * n) - 1 clamped to [0, n-1].
func nearestRankIdx(n, pct int) int {
	idx := (pct*n+99)/100 - 1
	return max(0, min(n-1, idx))
}
