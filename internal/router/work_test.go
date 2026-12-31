package router

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/therealshek/llmgate/internal/queue"
)

// TestRemainingWork checks that old, shorter and overlapping holds cannot dilute the estimate.
func TestRemainingWork(t *testing.T) {
	now := time.Now()
	epoch := make(chan struct{})
	w := slotWork{started: now.Add(-300 * time.Millisecond), unavailable: epoch, generation: 3}
	w.history[0] = workSample{finished: now, duration: 200 * time.Millisecond}
	w.history[1] = workSample{finished: now, duration: 800 * time.Millisecond}
	w.history[2] = workSample{finished: now, duration: time.Second}
	w.history[3] = workSample{finished: now, duration: 2 * time.Second, overlapped: true}
	w.history[4] = workSample{finished: now.Add(-2 * workHistoryTTL), duration: 4 * time.Second}

	if got := w.remaining(now, epoch, 3); got != 600*time.Millisecond {
		t.Fatal("expected average residual of 500ms and 700ms", got)
	}

	if w.remaining(now, make(chan struct{}), 3) != 0 || w.remaining(now, epoch, 4) != 0 ||
		w.remaining(now.Add(2*time.Second), epoch, 3) != 0 {
		t.Fatal("unmatched or exhausted history produced a prediction")
	}

	w.overlapped = true
	if got := w.remaining(now, epoch, 3); got != 1700*time.Millisecond {
		t.Fatal("expected overlapping history", got)
	}
}

// TestSlotWorkLifecycle checks overlap, wait timeouts and recovery after health or circuit changes.
func TestSlotWorkLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, health := newTestRouter(t, 2)
		a := acquireCircuit(t, r)
		_, b, err := r.Acquire(t.Context(), "a", &QueueWaitBudget{})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		b.RecordOutcome(InferenceSucceeded)
		b.Release()
		time.Sleep(100 * time.Millisecond)
		a.RecordOutcome(InferenceSucceeded)
		a.Release()
		a.Release()

		for _, w := range r.work {
			if w.next != 1 || !w.history[0].overlapped || !w.started.IsZero() {
				t.Fatal("overlap lost or duplicate sample")
			}
		}

		busy := acquireCircuit(t, r)
		_, _, err = r.Acquire(t.Context(), "b", &QueueWaitBudget{})
		if !errors.Is(err, queue.ErrTimeout) || r.work[0].started.IsZero() {
			t.Fatal("wait timeout cleared active work", err)
		}
		busy.RecordOutcome(InferenceFailed)
		busy.Release()
		if r.work[0].next != 1 {
			t.Fatal("failure trained the estimate")
		}

		health.set("a", false)
		health.set("a", true)
		fresh := acquireCircuit(t, r)
		if r.work[0].next != 0 {
			t.Fatal("health recovery reused old samples")
		}
		time.Sleep(time.Millisecond)
		fresh.RecordOutcome(InferenceSucceeded)
		fresh.Release()

		for range r.circuitOptions.FailureThreshold {
			failed := acquireCircuit(t, r)
			failed.RecordOutcome(InferenceFailed)
			failed.Release()
		}
		requireCircuitBlocked(t, r)
		time.Sleep(r.circuitOptions.Cooldown)

		trial := acquireCircuit(t, r)
		if r.work[0].next != 0 {
			t.Fatal("recovery trial reused pre-circuit samples")
		}
		trial.RecordOutcome(InferenceSucceeded)
		trial.Release()

		recovered := acquireCircuit(t, r)
		if r.work[0].next != 0 || r.work[0].generation != r.circuits[0].generation {
			t.Fatal("recovered backend retained trial history")
		}
		recovered.Release()
	})
}
