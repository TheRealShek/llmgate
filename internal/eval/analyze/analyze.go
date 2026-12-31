// Package analyze produces lean offline per-request latency breakdowns from saved eval artifacts.
// It is stdlib-only and reports missing or partial measurements honestly without inventing values.
package analyze

import (
	"fmt"
	"strings"

	"github.com/therealshek/llmgate/internal/eval/schema"
	"github.com/therealshek/llmgate/internal/eval/tracecapture"
)

// Options configures offline per-request analysis.
type Options struct {
	Manifest      *schema.Manifest
	ResultsSHA256 string
	Traces        []tracecapture.Record
	RequestID     string
}

// Entry pairs a saved ResultRow with derived client timings and optional gateway trace stages.
type Entry struct {
	Row          schema.ResultRow
	FirstTextMS  *float64
	CompletionMS *float64
	EstDecodeTPS *float64
	Gateway      *GatewaySummary
	Gaps         []string
}

// GatewaySummary holds gateway-clock offsets (ms from gateway request start) and per-attempt stages.
type GatewaySummary struct {
	Status              string
	ErrorKind           string
	SawEnd              bool
	QueueWaitMS         *float64
	QueueWaitPartial    bool
	FirstSSEEventMS     *float64
	LastObservedStageMS *float64
	Attempts            []AttemptSummary
}

// AttemptSummary groups derived stage durations for one gateway attempt (0 for pre-attempt stages).
type AttemptSummary struct {
	Number  int
	Backend string
	Stages  []StageSpan
}

// StageSpan records one derived duration between two gateway trace markers.
type StageSpan struct {
	Name       string
	DurationMS float64
}

type traceKey struct {
	runID string
	id    string
}

// stagePair defines a start->end stage duration derived from consecutive gateway markers.
type stagePair struct {
	start string
	end   string
	name  string
}

var stagePairs = []stagePair{
	{"request", "auth", "auth"},
	{"request", "cache", "auth_cache"},
	{"rate", "credit", "rate_limit"},
	{"template", "tokenize", "template"},
	{"tokenize", "budget", "tokenize"},
	{"tokenize", "count_error", "tokenize_err"},
	{"template", "count_error", "template_err"},
	{"budget", "reserve", "reserve"},
	{"budget", "denied", "reserve_denied"},
	{"generate", "first", "gen_to_first_sse"},
	{"first", "result", "first_sse_to_result"},
	{"generate", "result", "gen_total"},
	{"result", "release", "release"},
	{"release", "log", "log"},
	{"release", "log_error", "log_error"},
	{"log", "settle", "settle"},
	{"log", "settle_error", "settle_error"},
	{"log_error", "settle", "settle"},
	{"log_error", "settle_error", "settle_error"},
}

// Build validates artifact binding and returns per-request diagnostic entries.
func Build(rows []schema.ResultRow, opts Options) ([]Entry, error) {
	if opts.Manifest != nil && opts.ResultsSHA256 != "" &&
		opts.Manifest.ResultsSHA256 != "" && opts.Manifest.ResultsSHA256 != opts.ResultsSHA256 {
		return nil, fmt.Errorf("manifest results_sha256 (%s) does not match results (%s)",
			opts.Manifest.ResultsSHA256, opts.ResultsSHA256)
	}

	traceByKey := make(map[traceKey]tracecapture.Record, len(opts.Traces))
	for _, rec := range opts.Traces {
		k := traceKey{runID: rec.RunID, id: rec.ID}
		if _, dup := traceByKey[k]; dup {
			return nil, fmt.Errorf("duplicate trace record for run_id=%q id=%q", rec.RunID, rec.ID)
		}
		traceByKey[k] = rec
	}

	entries := make([]Entry, 0, len(rows))
	for _, row := range rows {
		if opts.RequestID != "" && row.ID != opts.RequestID {
			continue
		}
		if opts.Manifest != nil && opts.Manifest.RunID != "" && row.RunID != "" && row.RunID != opts.Manifest.RunID {
			return nil, fmt.Errorf("result row %q run_id=%q does not match manifest run_id=%q",
				row.ID, row.RunID, opts.Manifest.RunID)
		}
		entries = append(entries, analyzeRow(row, traceByKey, opts.Traces != nil))
	}
	return entries, nil
}

func analyzeRow(row schema.ResultRow, traceByKey map[traceKey]tracecapture.Record, tracesLoaded bool) Entry {
	entry := Entry{Row: row}

	if row.ActualStartNS != nil {
		start := *row.ActualStartNS
		if row.FirstTextNS != nil && *row.FirstTextNS >= start {
			entry.FirstTextMS = nsToMS(*row.FirstTextNS - start)
		}
		if row.EndNS != nil && *row.EndNS >= start {
			entry.CompletionMS = nsToMS(*row.EndNS - start)
		}
	}

	if row.Stream && row.CompletionTokens != nil && *row.CompletionTokens > 1 &&
		row.FirstTextNS != nil && row.LastTextNS != nil && *row.LastTextNS > *row.FirstTextNS {
		windowS := float64(*row.LastTextNS-*row.FirstTextNS) / float64(schema.MSToNS*1000)
		tps := float64(*row.CompletionTokens-1) / windowS
		entry.EstDecodeTPS = &tps
	}

	if !row.Stream {
		entry.Gaps = append(entry.Gaps, "non-streaming: first_text and est_decode_tps n/a")
	} else if entry.FirstTextMS == nil && row.ClientStatus != schema.ClientStatusMissedStart {
		entry.Gaps = append(entry.Gaps, "first nonempty text not observed")
	}
	if row.CompletionTokens == nil {
		entry.Gaps = append(entry.Gaps, "usage completion_tokens absent")
	}
	if row.Timings == nil {
		entry.Gaps = append(entry.Gaps, "engine timings absent")
	}

	if !tracesLoaded {
		return entry
	}
	// Never attach a gateway trace to a request that never started.
	if row.ClientStatus == schema.ClientStatusMissedStart {
		entry.Gaps = append(entry.Gaps, "missed_start: skipped gateway trace")
		return entry
	}

	rec, ok := traceByKey[traceKey{runID: row.RunID, id: row.ID}]
	if !ok {
		entry.Gateway = &GatewaySummary{Status: "missing", ErrorKind: "no_trace_record"}
		entry.Gaps = append(entry.Gaps, "trace missing for (run_id, id)")
		return entry
	}
	// Require positive request_id binding when pairing an event-bearing trace.
	if row.RequestID != "" && rec.RequestID != "" && row.RequestID != rec.RequestID {
		entry.Gateway = &GatewaySummary{Status: "mismatch", ErrorKind: "request_id_mismatch"}
		entry.Gaps = append(entry.Gaps, "trace request_id does not match result request_id")
		return entry
	}
	if len(rec.Events) > 0 && (row.RequestID == "" || rec.RequestID == "") {
		entry.Gaps = append(entry.Gaps, "trace request_id binding unverified")
	}

	gs, traceGaps := summarizeTrace(rec)
	entry.Gateway = &gs
	entry.Gaps = append(entry.Gaps, traceGaps...)
	return entry
}

// summarizeTrace derives stage spans using gateway-clock offsets (ms since gateway request start).
// Queue wait (wait -> slot) is tracked separately, and first_sse_event may precede visible text.
func summarizeTrace(rec tracecapture.Record) (GatewaySummary, []string) {
	gs := GatewaySummary{
		Status:    rec.Status,
		ErrorKind: rec.ErrorKind,
		SawEnd:    rec.SawEnd,
	}
	var gaps []string

	if rec.Status != tracecapture.StatusComplete {
		if rec.ErrorKind != "" {
			gaps = append(gaps, fmt.Sprintf("trace %s (%s)", rec.Status, rec.ErrorKind))
		} else {
			gaps = append(gaps, fmt.Sprintf("trace %s", rec.Status))
		}
	}
	if len(rec.Events) == 0 {
		return gs, gaps
	}

	// Gateway event timestamps are already relative to gateway request start.
	gs.LastObservedStageMS = usToMS(rec.Events[len(rec.Events)-1].Micros)

	marks := make(map[string]int64, 8)
	var (
		curAttemptIdx  = -1
		curAttemptNum  int
		waitStart      *int64
		totalQueueWait int64
		sawQueueSpan   bool
		unmatchedWaits int
	)

	ensureAttempt := func(num int) int {
		if curAttemptIdx >= 0 && gs.Attempts[curAttemptIdx].Number == num {
			return curAttemptIdx
		}
		gs.Attempts = append(gs.Attempts, AttemptSummary{Number: num})
		curAttemptIdx = len(gs.Attempts) - 1
		return curAttemptIdx
	}

	for _, ev := range rec.Events {
		switch ev.Stage {
		case "attempt":
			if waitStart != nil {
				unmatchedWaits++
				waitStart = nil
			}
			if ev.Attempt > 0 {
				curAttemptNum = ev.Attempt
			} else {
				curAttemptNum++
			}
			ensureAttempt(curAttemptNum)
			// Clear per-attempt markers so a retry cannot pair across attempts.
			for _, k := range []string{"template", "tokenize", "budget", "generate", "first", "result", "release"} {
				delete(marks, k)
			}
			continue
		case "select", "slot", "generate":
			if ev.Backend != "" {
				idx := ensureAttempt(curAttemptNum)
				gs.Attempts[idx].Backend = ev.Backend
			}
		}

		// Queue wait is tracked separately from stagePairs so unmatched waits are flagged.
		if ev.Stage == "wait" {
			u := ev.Micros
			waitStart = &u
		} else if ev.Stage == "slot" && waitStart != nil {
			if ev.Micros >= *waitStart {
				totalQueueWait += ev.Micros - *waitStart
				sawQueueSpan = true
				idx := ensureAttempt(curAttemptNum)
				gs.Attempts[idx].Stages = append(gs.Attempts[idx].Stages, StageSpan{
					Name:       "queue_wait",
					DurationMS: float64(ev.Micros-*waitStart) / 1000.0,
				})
			}
			waitStart = nil
		}

		if ev.Stage == "first" && gs.FirstSSEEventMS == nil {
			gs.FirstSSEEventMS = usToMS(ev.Micros)
		}

		for _, p := range stagePairs {
			if p.end != ev.Stage {
				continue
			}
			startUS, ok := marks[p.start]
			if !ok || ev.Micros < startUS {
				continue
			}
			idx := ensureAttempt(curAttemptNum)
			gs.Attempts[idx].Stages = append(gs.Attempts[idx].Stages, StageSpan{
				Name:       p.name,
				DurationMS: float64(ev.Micros-startUS) / 1000.0,
			})
			// Keep "request" until "auth" so cache hits still report full auth duration.
			// Keep "generate" until "result" so gen_to_first_sse and gen_total both derive cleanly.
			if !(p.start == "request" && p.end == "cache") && !(p.start == "generate" && p.end == "first") {
				delete(marks, p.start)
			}
		}

		marks[ev.Stage] = ev.Micros
	}

	if waitStart != nil {
		unmatchedWaits++
	}
	if sawQueueSpan {
		gs.QueueWaitMS = usToMS(totalQueueWait)
	}
	if unmatchedWaits > 0 {
		gs.QueueWaitPartial = true
		gaps = append(gaps, fmt.Sprintf("unmatched queue wait on %d attempt(s); queue_wait excludes it", unmatchedWaits))
	}
	if !rec.SawEnd {
		gaps = append(gaps, "trace missing end marker; last_stage stops at last retained event")
	}

	return gs, gaps
}

// FormatText renders a readable, structured per-request summary with client and gateway clocks separated.
func FormatText(entries []Entry) string {
	if len(entries) == 0 {
		return "no matching requests\n"
	}

	var b strings.Builder
	for i, e := range entries {
		if i > 0 {
			b.WriteByte('\n')
		}
		row := e.Row
		fmt.Fprintf(&b, "%s  %s", row.ID, row.ClientStatus)
		var meta []string
		if row.HTTPStatus != nil {
			meta = append(meta, fmt.Sprintf("http %d", *row.HTTPStatus))
		}
		if row.FinishReason != "" {
			meta = append(meta, row.FinishReason)
		}
		if len(meta) > 0 {
			fmt.Fprintf(&b, " (%s)", strings.Join(meta, ", "))
		}
		b.WriteByte('\n')

		b.WriteString("  client\n")
		fmt.Fprintf(&b, "    %-22s %s\n", "first nonempty text", fmtMS(e.FirstTextMS))
		fmt.Fprintf(&b, "    %-22s %s\n", "completion", fmtMS(e.CompletionMS))
		est := fmtFloat(e.EstDecodeTPS, " tok/s")
		if e.EstDecodeTPS != nil {
			est += " (est.)"
		}
		fmt.Fprintf(&b, "    %-22s %s\n", "decode speed", est)
		if row.Timings != nil && row.Timings.PredictedPerSecond != nil {
			fmt.Fprintf(&b, "    %-22s %s\n", "engine speed", fmtFloat(row.Timings.PredictedPerSecond, " tok/s"))
		}

		if g := e.Gateway; g != nil {
			b.WriteString("  gateway (ms from gateway start)\n")
			fmt.Fprintf(&b, "    %-22s %s\n", "status", g.Status)
			qw := fmtMS(g.QueueWaitMS)
			if g.QueueWaitPartial {
				qw += " (partial)"
			}
			fmt.Fprintf(&b, "    %-22s %s\n", "queue wait", qw)
			fmt.Fprintf(&b, "    %-22s %s\n", "first sse event", fmtMS(g.FirstSSEEventMS))
			fmt.Fprintf(&b, "    %-22s %s\n", "last stage", fmtMS(g.LastObservedStageMS))
			for _, att := range g.Attempts {
				if att.Number == 0 && len(att.Stages) == 0 && att.Backend == "" {
					continue
				}
				label := "pre"
				if att.Number > 0 {
					label = fmt.Sprintf("attempt %d", att.Number)
					if att.Backend != "" {
						label += " (" + att.Backend + ")"
					} else {
						label += " (no backend selected)"
					}
				} else if att.Backend != "" {
					label += " (" + att.Backend + ")"
				}
				fmt.Fprintf(&b, "    %s\n", label)
				for _, st := range att.Stages {
					fmt.Fprintf(&b, "      %-20s %.2fms\n", st.Name, st.DurationMS)
				}
			}
		}

		if len(e.Gaps) > 0 {
			b.WriteString("  gaps\n")
			for _, gap := range e.Gaps {
				fmt.Fprintf(&b, "    - %s\n", gap)
			}
		}
	}
	return b.String()
}

func nsToMS(ns int64) *float64 {
	v := float64(ns) / float64(schema.MSToNS)
	return &v
}

func usToMS(us int64) *float64 {
	v := float64(us) / 1000.0
	return &v
}

func fmtMS(v *float64) string {
	if v == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.2fms", *v)
}

func fmtFloat(v *float64, suffix string) string {
	if v == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.2f%s", *v, suffix)
}
