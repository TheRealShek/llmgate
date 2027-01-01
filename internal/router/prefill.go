package router

import (
	"context"
	"crypto/sha256"
	"slices"
	"time"

	"github.com/therealshek/llmgate/internal/trace"
)

const (
	minPrefillSamples = 3
	minSavingPercent  = 20
)

// Prompt groups comparable requests before model-specific token counting.
type Prompt struct {
	Scope [sha256.Size]byte
	Bytes int
}

type prefillSample struct {
	prompt    Prompt
	duration  time.Duration
	highReuse bool
}

// prefill uses an upper median so a single fast sample cannot justify waiting.
func (w *slotWork) prefill(prompt Prompt, highReuse bool, now time.Time) time.Duration {
	var times [workHistorySize]time.Duration
	n := 0
	for _, hold := range w.history {
		s := hold.prefill
		if s.duration <= 0 || s.highReuse != highReuse || s.prompt.Scope != prompt.Scope || now.Sub(hold.finished) >= workHistoryTTL {
			continue
		}
		// Input bytes are a size proxy. Avoid extrapolating beyond 25% in either direction.
		if s.prompt.Bytes < prompt.Bytes-prompt.Bytes/4 || s.prompt.Bytes > prompt.Bytes+prompt.Bytes/4 {
			continue
		}
		times[n] = s.duration
		n++
	}
	if n < minPrefillSamples {
		return 0
	}
	slices.Sort(times[:n])
	return times[n/2]
}

// estimatePrefill assumes an in-flight prefix survives only for the hypothetical
// next request. The actual KV prediction for a busy slot remains unknown.
func (r *Router) estimatePrefill(i int, p *Prefix, now time.Time, lost <-chan struct{}) time.Duration {
	if p.ReuseKey == nil || p.Prompt.Bytes <= 0 {
		return 0
	}
	w := &r.work[i]
	if w.unavailable != lost || w.generation != r.circuits[i].generation {
		return 0
	}

	switch r.assigned[i] {
	case 0:
		prediction := w.predict(*p.ReuseKey, now, lost, w.generation)
		if prediction == "unknown" {
			return 0
		}
		return w.prefill(p.Prompt, prediction == "match", now)
	case 1:
		if w.runningPrefix == nil || w.started.IsZero() {
			return 0
		}
		return w.prefill(p.Prompt, *w.runningPrefix == *p.ReuseKey, now)
	default:
		return 0
	}
}

// compareIdle recommends waiting only for a material saving within the remaining budget.
// Zero durations mean unavailable. Admission always follows the existing policy.
func compareIdle(wait, prefill, idle, budget time.Duration) string {
	if wait <= 0 || prefill <= 0 || idle <= 0 {
		return "unknown"
	}
	if wait >= budget {
		return "budget"
	}

	// Engine samples are bounded to less than one hour before conversion.
	limit := idle * (100 - minSavingPercent) / 100
	if wait <= limit-prefill {
		return "wait"
	}
	return "idle"
}

// forecast records a shadow comparison without acquiring the alternative slot.
func (a *Assignment) forecast(ctx context.Context, p *Prefix, now time.Time, lost <-chan struct{}, budget time.Duration) {
	if p.Prompt.Bytes == 0 {
		return
	}
	r := a.router
	a.sample.prompt = p.Prompt
	a.prefill = r.estimatePrefill(a.index, p, now, lost)
	trace.Emit(ctx, trace.Event{Stage: "prefill", Backend: r.targets[a.index].Name, Value: a.prefill.Microseconds()})
	if !a.firstWaiter || p.idle < 0 {
		return
	}
	a.advice = compareIdle(a.predicted, a.prefill, p.idlePrefill, budget)
	event := trace.Event{
		Stage:   "shadow",
		Backend: r.targets[p.idle].Name,
		Detail:  a.advice,
		Extra:   p.idlePrefill.Microseconds(),
	}
	if a.predicted > 0 && a.prefill > 0 {
		event.Value = a.predicted.Microseconds() + a.prefill.Microseconds()
	}
	trace.Emit(ctx, event)
}

// Forecast returns the immutable selection-time prefill estimate and comparison, if any.
func (a *Assignment) Forecast() (time.Duration, string) { return a.prefill, a.advice }

// RecordPrefill attaches a validated report before release. Only successful holds enter history.
func (a *Assignment) RecordPrefill(duration time.Duration, highReuse bool) {
	a.router.mu.Lock()
	defer a.router.mu.Unlock()
	if a.released || a.sample.prompt.Bytes == 0 || duration <= 0 || duration >= time.Hour || a.sample.duration != 0 {
		return
	}
	a.sample.duration = duration
	a.sample.highReuse = highReuse
}
