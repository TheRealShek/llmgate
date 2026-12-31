// Package queue bounds active inference and waiting requests for one backend.
package queue

import (
	"container/list"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/therealshek/llmgate/internal/trace"
)

// Options defines local backend capacity. Capacity may be zero to disable waiting.
type Options struct {
	Slots       int
	Capacity    int
	WaitTimeout time.Duration
}

// State is a snapshot of occupied slots and waiting requests.
type State struct {
	Active  int
	Waiting int
}

// WaitOptions bounds this acquisition by the request's remaining wait budget.
// Nil signals are disabled; either closed signal interrupts capacity acquisition.
type WaitOptions struct {
	Deadline           time.Time
	BackendUnavailable <-chan struct{}
	CircuitOpened      <-chan struct{}
}

type waiter struct {
	ready   chan struct{}
	granted bool
}

// Queue owns a FIFO waiting list and slot count, protected by one mutex.
// It creates no worker goroutines and retains no request bodies or contexts.
type Queue struct {
	mu      sync.Mutex
	options Options
	active  int
	waiting list.List
}

// New validates capacity and constructs an empty queue for one backend.
func New(options Options) (*Queue, error) {
	if options.Slots <= 0 || options.Capacity < 0 || options.WaitTimeout <= 0 ||
		options.Capacity > int(^uint(0)>>1)-options.Slots {
		return nil, fmt.Errorf("configure inference queue: positive slots and timeout, and nonnegative capacity required")
	}

	return &Queue{options: options}, nil
}

// WaitTimeout returns the immutable per-backend queue-wait limit.
func (q *Queue) WaitTimeout() time.Duration { return q.options.WaitTimeout }

// Slots returns the immutable active request limit.
func (q *Queue) Slots() int { return q.options.Slots }

// Limit returns the maximum number of active and waiting requests together.
// Options are immutable after construction.
func (q *Queue) Limit() int {
	return q.options.Slots + q.options.Capacity
}

// State returns the current local load without exposing mutable queue state.
func (q *Queue) State() State {
	q.mu.Lock()
	defer q.mu.Unlock()

	return State{Active: q.active, Waiting: q.waiting.Len()}
}

// Acquire waits for a slot or rejects when full, timed out, canceled, or interrupted.
// Successful callers own an idempotent release function and must defer it.
func (q *Queue) Acquire(ctx context.Context, options WaitOptions) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if q == nil {
		return nil, ErrUnavailable
	}

	// An alternate inherits at most the time left from the first queue.
	deadline := time.Now().Add(q.options.WaitTimeout)
	if !options.Deadline.IsZero() && options.Deadline.Before(deadline) {
		deadline = options.Deadline
	}

	q.mu.Lock()
	if err := waitError(ctx, deadline, options); err != nil {
		q.mu.Unlock()
		return nil, err
	}

	if q.active < q.options.Slots {
		q.active++
		q.mu.Unlock()

		return sync.OnceFunc(q.release), nil
	}

	if q.waiting.Len() >= q.options.Capacity {
		q.mu.Unlock()

		return nil, ErrFull
	}

	// Enqueue under the lock, then wait without blocking slot releases.
	pending := &waiter{ready: make(chan struct{})}
	element := q.waiting.PushBack(pending)
	trace.Emit(ctx, trace.Event{Stage: "wait", Value: int64(q.waiting.Len()), Extra: int64(q.options.Capacity)})
	q.mu.Unlock()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	case <-options.BackendUnavailable:
	case <-options.CircuitOpened:
	case <-pending.ready:
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	// A grant can race cancellation or expiry. Return its slot before rejecting,
	// so a disconnected or expired waiter cannot consume backend capacity.
	if err := waitError(ctx, deadline, options); err != nil {
		if pending.granted {
			q.releaseLocked()
		} else {
			q.waiting.Remove(element)
		}

		return nil, err
	}

	return sync.OnceFunc(q.release), nil
}

// waitError checks cancellation and expiry before backend interruption.
func waitError(ctx context.Context, deadline time.Time, options WaitOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if !time.Now().Before(deadline) {
		return ErrTimeout
	}

	select {
	case <-options.BackendUnavailable:
		return ErrInterrupted
	case <-options.CircuitOpened:
		return ErrInterrupted
	default:
		return nil
	}
}

// release returns a slot under the same lock used to enqueue waiters.
func (q *Queue) release() {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.releaseLocked()
}

// releaseLocked hands a slot directly to the oldest waiter when possible.
func (q *Queue) releaseLocked() {
	q.active--
	if next := q.waiting.Front(); next != nil {
		pending := q.waiting.Remove(next).(*waiter)
		pending.granted = true
		q.active++

		close(pending.ready)
	}
}
