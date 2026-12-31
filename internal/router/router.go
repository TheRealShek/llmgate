// Package router selects healthy backends and owns local assignment lifetimes.
package router

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/therealshek/llmgate/internal/queue"
	"github.com/therealshek/llmgate/internal/trace"
)

// Health supplies current availability and a signal closed when health is lost.
type Health interface {
	Availability(string) (bool, <-chan struct{})
}

// QueueWaitBudget carries remaining acquisition time across backend selections.
// The request goroutine owns it. Generation and accounting time do not consume it.
type QueueWaitBudget struct {
	initialized bool
	remaining   time.Duration
}

// Target connects a configured backend name to its local inference queue.
type Target struct {
	Name      string
	Admission *queue.Queue
}

// Router protects assignment counts and tie rotation with one mutex.
// Counts include preparation, inference, and waiting, but exclude final accounting.
type Router struct {
	mu             sync.Mutex
	targets        []Target
	health         Health
	assigned       []int
	next           int
	circuits       []circuitState
	circuitOptions CircuitOptions
}

// New copies targets with validated, unique names. Health must be shared with readiness.
// The router creates no workers. Only Acquire callers may use its target queues.
func New(targets []Target, health Health, options CircuitOptions) *Router {
	if options.FailureThreshold <= 0 {
		options.FailureThreshold = 3
	}

	if options.Cooldown <= 0 {
		options.Cooldown = 10 * time.Second
	}

	circuits := make([]circuitState, len(targets))
	for i := range circuits {
		circuits[i].interrupted = make(chan struct{})
	}

	return &Router{
		targets:        slices.Clone(targets),
		health:         health,
		assigned:       make([]int, len(targets)),
		circuits:       circuits,
		circuitOptions: options,
	}
}

// Select chooses a healthy backend for model listing without taking inference capacity.
func (r *Router) Select() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	index, _, err := r.choose(context.Background(), false, "")
	if err != nil {
		return "", err
	}

	return r.targets[index].Name, nil
}

// Acquire assigns a request before waiting on its queue, so concurrent selections
// see the assignment immediately. Excluded is a previously failed backend name,
// or empty on the first attempt. Callers must defer Assignment.Release and
// report inference outcomes before release. Budget must be non-nil and owned by
// this request, so a different backend only receives the remaining acquisition time.
func (r *Router) Acquire(ctx context.Context, excluded string, budget *QueueWaitBudget) (string, *Assignment, error) {
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}

	waitStarted := time.Now()

	// Count the assignment under the selection lock so concurrent callers see it.
	r.mu.Lock()

	index, unavailable, err := r.choose(ctx, true, excluded)
	if err != nil {
		r.mu.Unlock()
		return "", nil, err
	}

	trace.Emit(ctx, trace.Event{Stage: "select", Backend: r.targets[index].Name, Value: int64(r.assigned[index])})
	r.assigned[index]++

	assignment := &Assignment{router: r, index: index, generation: r.circuits[index].generation}

	interrupted := r.circuits[index].interrupted
	if !r.circuits[index].openedUntil.IsZero() {
		r.circuits[index].trial = true
	}
	r.mu.Unlock()

	admission := r.targets[index].Admission
	if admission == nil {
		assignment.Release()
		return r.targets[index].Name, nil, queue.ErrUnavailable
	}

	// Wait outside the router lock and charge elapsed time to the shared budget.
	if !budget.initialized {
		budget.remaining = admission.WaitTimeout()
		budget.initialized = true
	}

	defer func() { budget.remaining -= time.Since(waitStarted) }()

	release, err := admission.Acquire(ctx, queue.WaitOptions{
		Deadline:           waitStarted.Add(budget.remaining),
		BackendUnavailable: unavailable,
		CircuitOpened:      interrupted,
	})
	if err != nil {
		assignment.Release()

		if errors.Is(err, queue.ErrInterrupted) {
			err = ErrBackendUnavailable
		}

		return r.targets[index].Name, nil, err
	}

	// A grant may race a circuit opening or a failed health probe.
	r.mu.Lock()
	assignment.releaseSlot = release
	stale := assignment.generation != r.circuits[index].generation

	select {
	case <-unavailable:
		stale = true
	default:
	}
	r.mu.Unlock()

	if stale {
		assignment.Release()
		return r.targets[index].Name, nil, ErrBackendUnavailable
	}

	return r.targets[index].Name, assignment, nil
}

// choose runs under the router lock and rotates the starting point for ties.
func (r *Router) choose(ctx context.Context, bounded bool, excluded string) (int, <-chan struct{}, error) {
	if r.health == nil {
		return -1, nil, ErrNoBackend
	}

	selected := -1
	var bestPosition int

	var unavailable <-chan struct{}

	healthy := false

	// Compare eligible targets in rotation order.
	for offset := range r.targets {
		index := (r.next + offset) % len(r.targets)

		target := r.targets[index]
		candidate := trace.Event{Stage: "candidate", Backend: target.Name, Value: int64(r.assigned[index])}
		if target.Name == excluded {
			candidate.Detail = "excluded"
			trace.Emit(ctx, candidate)
			continue
		}

		available, lost := r.health.Availability(target.Name)

		if !available || !r.circuits[index].available(time.Now(), bounded) {
			candidate.Detail = "unhealthy"
			if available {
				candidate.Detail = "circuit open"
			}
			trace.Emit(ctx, candidate)
			continue
		}

		healthy = true

		if bounded && target.Admission != nil && r.assigned[index] >= target.Admission.Limit() {
			candidate.Detail = "full"
			trace.Emit(ctx, candidate)
			continue
		}

		trace.Emit(ctx, candidate)
		// Include assignments still on their way to the queue. Position zero
		// means this request can start without waiting for a slot.
		position := 0
		if bounded && target.Admission != nil {
			position = max(0, r.assigned[index]-target.Admission.Slots()+1)
		}

		if selected < 0 || position < bestPosition ||
			(position == bestPosition && r.assigned[index] < r.assigned[selected]) {
			bestPosition = position
			selected = index
			unavailable = lost
		}
	}

	// Distinguish exhausted capacity from a lack of usable backends.
	if selected < 0 {
		if healthy {
			return -1, nil, queue.ErrFull
		}

		return -1, nil, ErrNoBackend
	}

	r.next = (selected + 1) % len(r.targets)

	return selected, unavailable, nil
}
