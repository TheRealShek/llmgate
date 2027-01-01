package router

import (
	"crypto/sha256"
	"time"
)

const (
	workHistorySize = 32
	workHistoryTTL  = time.Minute
)

type workSample struct {
	finished   time.Time
	duration   time.Duration
	prefill    prefillSample
	overlapped bool
}

// slotWork tracks one backend's single slot under the router lock.
// The probe channel and circuit generation identify one healthy period.
type slotWork struct {
	unavailable   <-chan struct{}
	generation    uint64
	started       time.Time
	overlapped    bool
	history       [workHistorySize]workSample
	next          int
	runningPrefix *[sha256.Size]byte
	lastPrefix    *[sha256.Size]byte
}

// PrefixPrediction is the selection-time forecast, empty for unsupported requests.
func (a *Assignment) PrefixPrediction() string {
	return a.prediction
}

// predict compares an idle slot only within the same healthy period.
func (w *slotWork) predict(key [sha256.Size]byte, now time.Time, unavailable <-chan struct{}, generation uint64) string {
	if w.lastPrefix == nil || w.unavailable != unavailable || w.generation != generation {
		return "unknown"
	}

	// The newest successful sample also timestamps the last slot occupant.
	latest := w.history[(w.next+len(w.history)-1)%len(w.history)]
	if now.Sub(latest.finished) >= workHistoryTTL {
		return "unknown"
	}
	if *w.lastPrefix == key {
		return "match"
	}

	return "miss"
}

// startWork marks both sides of concurrent slot ownership, even if one finishes first.
func (r *Router) startWork(index int, unavailable <-chan struct{}) {
	w := &r.work[index]
	generation := r.circuits[index].generation
	if w.unavailable != unavailable || w.generation != generation {
		*w = slotWork{unavailable: unavailable, generation: generation}
	}

	w.overlapped = false
	for i := range r.work {
		if i != index && !r.work[i].started.IsZero() {
			w.overlapped = true
			r.work[i].overlapped = true
		}
	}

	w.started = time.Now()
}

// finish remembers successful slot occupancy, including preparation and client delivery.
func (w *slotWork) finish(now time.Time, sample prefillSample) {
	w.history[w.next] = workSample{prefill: sample, finished: now, duration: now.Sub(w.started), overlapped: w.overlapped}
	w.next = (w.next + 1) % len(w.history)
}

// remaining averages residual lifetimes of comparable requests that lasted
// longer than the elapsed time. Zero means there is no usable history.
func (w *slotWork) remaining(now time.Time, unavailable <-chan struct{}, generation uint64) time.Duration {
	if w.started.IsZero() || w.unavailable != unavailable || w.generation != generation {
		return 0
	}

	elapsed := now.Sub(w.started)
	var mean time.Duration
	var count int
	for _, s := range w.history {
		if s.duration <= elapsed || s.overlapped != w.overlapped || now.Sub(s.finished) > workHistoryTTL {
			continue
		}

		count++
		mean += (s.duration - elapsed - mean) / time.Duration(count)
	}

	return mean
}

// FirstWaitEstimate reports the prediction made before joining a single-slot
// backend behind one assignment. Zero with true means history was unavailable.
func (a *Assignment) FirstWaitEstimate() (time.Duration, bool) {
	return a.predicted, a.firstWaiter
}
