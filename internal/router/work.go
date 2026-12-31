package router

import "time"

const (
	workHistorySize = 32
	workHistoryTTL  = time.Minute
)

type workSample struct {
	finished   time.Time
	duration   time.Duration
	overlapped bool
}

// slotWork tracks one backend's single slot under the router lock.
// The probe channel and circuit generation identify one healthy period.
type slotWork struct {
	unavailable <-chan struct{}
	generation  uint64
	started     time.Time
	overlapped  bool
	history     [workHistorySize]workSample
	next        int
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
func (w *slotWork) finish(now time.Time) {
	w.history[w.next] = workSample{finished: now, duration: now.Sub(w.started), overlapped: w.overlapped}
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
