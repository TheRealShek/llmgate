package router

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/therealshek/llmgate/internal/backend"
	"github.com/therealshek/llmgate/internal/queue"
)

type testHealth struct {
	mu          sync.Mutex
	states      []backend.State
	unavailable map[string]chan struct{}
}

func (h *testHealth) Availability(name string) (bool, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.unavailable == nil {
		h.unavailable = make(map[string]chan struct{})
	}

	for _, state := range h.states {
		if state.Name == name {
			if h.unavailable[name] == nil {
				h.unavailable[name] = make(chan struct{})
			}

			return state.Healthy, h.unavailable[name]
		}
	}

	return false, nil
}
func (h *testHealth) set(name string, healthy bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for i := range h.states {
		if h.states[i].Name == name && h.states[i].Healthy != healthy {
			if h.unavailable == nil {
				h.unavailable = make(map[string]chan struct{})
			}

			if healthy {
				h.unavailable[name] = make(chan struct{})
			} else if h.unavailable[name] != nil {
				close(h.unavailable[name])
			}

			h.states[i].Healthy = healthy
		}
	}
}
func newTestRouter(t *testing.T, capacity int) (*Router, *testHealth) {
	t.Helper()

	targets := make([]Target, 0, 2)
	health := &testHealth{}

	for _, name := range []string{"a", "b"} {
		q, err := queue.New(queue.Options{Slots: 1, Capacity: capacity, WaitTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}

		targets = append(targets, Target{Name: name, Admission: q})
		health.states = append(health.states, backend.State{Name: name, Healthy: true})
	}

	return New(targets, health, CircuitOptions{}), health
}

// TestRoutingSelection checks least load, rotating ties, healthy exclusion, and model-list bypass.
func TestRoutingSelection(t *testing.T) {
	r, health := newTestRouter(t, 0)
	for _, want := range []string{"a", "b", "a", "b"} {
		name, assignment, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
		if err != nil || name != want {
			t.Fatalf("selection = %s, %v; want %s", name, err, want)
		}

		assignment.Release()
		assignment.Release()
	}

	name, assignmentA, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
	if err != nil || name != "a" {
		t.Fatal(name, err)
	}
	defer assignmentA.Release()

	name, assignmentB, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
	if err != nil || name != "b" {
		t.Fatal(name, err)
	}
	defer assignmentB.Release()

	if _, _, err := r.Acquire(t.Context(), "", &QueueWaitBudget{}); !errors.Is(err, queue.ErrFull) {
		t.Fatal("saturation", err)
	}

	if _, err := r.Select(); err != nil {
		t.Fatal("model listing consumed capacity", err)
	}

	assignmentA.Release()
	health.set("a", false)

	if _, _, err := r.Acquire(t.Context(), "", &QueueWaitBudget{}); !errors.Is(err, queue.ErrFull) {
		t.Fatal("unhealthy backend used", err)
	}

	health.set("b", false)

	if _, _, err := r.Acquire(t.Context(), "", &QueueWaitBudget{}); !errors.Is(err, ErrNoBackend) {
		t.Fatal("missing health", err)
	}

	health.set("a", true)

	name, assignment, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
	if err != nil || name != "a" {
		t.Fatal("recovery", name, err)
	}

	assignment.Release()
}

func TestAcquirePrefersFreeSlotOverWaitingOnSmallerBackend(t *testing.T) {
	r, _ := newTestRouter(t, 1)
	larger, err := queue.New(queue.Options{Slots: 2, Capacity: 1, WaitTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	r.targets[1].Admission = larger

	for _, want := range []string{"a", "b", "b"} {
		name, assignment, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
		if err != nil {
			t.Fatalf("waiting on %q with capacity available on b: %v", name, err)
		}
		t.Cleanup(assignment.Release)

		if name != want {
			t.Fatalf("selected %q, want %q", name, want)
		}
	}
}

func TestChooseBusyBackends(t *testing.T) {
	r, _ := newTestRouter(t, 4)
	larger, err := queue.New(queue.Options{Slots: 3, Capacity: 4, WaitTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	r.targets[1].Admission = larger

	for _, tc := range []struct {
		name       string
		assigned   []int
		next, want int
	}{
		{"shorter queue beats fewer assignments", []int{3, 4}, 0, 1},
		{"equal queues favor fewer assignments before rotation", []int{2, 4}, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r.assigned = tc.assigned
			r.next = tc.next

			got, _, err := r.choose(t.Context(), true, "", nil, time.Now())
			if err != nil || got != tc.want {
				t.Fatalf("selected index %d, want %d, err=%v", got, tc.want, err)
			}
		})
	}
}

// TestRoutingWaitCleanup checks cancellation, expiry, and successful handoff clear assignments on either backend.
func TestRoutingWaitCleanup(t *testing.T) {
	for _, target := range []string{"a", "b"} {
		for _, outcome := range []string{"cancel", "timeout", "grant"} {
			t.Run(target+"/"+outcome, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					r, health := newTestRouter(t, 1)

					other := "a"
					if target == "a" {
						other = "b"
					}

					health.set(other, false)

					name, assignment, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
					if err != nil || name != target {
						t.Fatal(name, err)
					}
					defer assignment.Release()

					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()

					done := make(chan error, 1)

					go func() {
						_, nextAssignment, err := r.Acquire(ctx, "", &QueueWaitBudget{})
						if err == nil {
							nextAssignment.Release()
						}

						done <- err
					}()

					synctest.Wait()

					if _, _, err := r.Acquire(t.Context(), "", &QueueWaitBudget{}); !errors.Is(err, queue.ErrFull) {
						t.Fatal("waiting assignment unbounded", err)
					}

					switch outcome {
					case "cancel":
						cancel()
					case "timeout":
						time.Sleep(time.Second)
					case "grant":
						assignment.Release()
					}

					err = <-done
					if (outcome == "cancel" && !errors.Is(err, context.Canceled)) ||
						(outcome == "timeout" && !errors.Is(err, queue.ErrTimeout)) || (outcome == "grant" && err != nil) {
						t.Fatal(outcome, err)
					}

					assignment.Release()

					for i, entry := range r.targets {
						if r.assigned[i] != 0 || entry.Admission.State() != (queue.State{}) {
							t.Fatal("load leaked", entry.Name, r.assigned[i], entry.Admission.State())
						}
					}
				})
			})
		}
	}
}

// TestRoutingConcurrentBound checks concurrent selection fills both backends without exceeding capacity.
func TestRoutingConcurrentBound(t *testing.T) {
	r, _ := newTestRouter(t, 0)
	entered := make(chan string, 40)
	leave := make(chan struct{})

	var workers sync.WaitGroup
	for range 40 {
		workers.Go(func() {
			name, assignment, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
			if err != nil {
				if !errors.Is(err, queue.ErrFull) {
					t.Error(err)
				}

				entered <- ""

				return
			}

			entered <- name

			<-leave
			assignment.Release()
		})
	}

	counts := map[string]int{}
	for range 40 {
		counts[<-entered]++
	}

	close(leave)
	workers.Wait()

	if counts["a"] != 1 || counts["b"] != 1 || counts[""] != 38 {
		t.Fatal(counts)
	}

	for i, target := range r.targets {
		if r.assigned[i] != 0 || target.Admission.State() != (queue.State{}) {
			t.Fatal("concurrent cleanup leaked")
		}
	}
}

// TestRoutingUnavailable checks missing health, empty configuration, and canceled requests fail closed.
func TestRoutingUnavailable(t *testing.T) {
	r, _ := newTestRouter(t, 0)

	r.health = nil
	if _, _, err := r.Acquire(t.Context(), "", &QueueWaitBudget{}); !errors.Is(err, ErrNoBackend) {
		t.Fatal(err)
	}

	empty := New(nil, &testHealth{}, CircuitOptions{})
	if _, err := empty.Select(); !errors.Is(err, ErrNoBackend) {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, _, err := r.Acquire(ctx, "", &QueueWaitBudget{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// TestRoutingExclusion checks a retry cannot return to its previously failed target.
func TestRoutingExclusion(t *testing.T) {
	r, health := newTestRouter(t, 0)

	name, assignment, err := r.Acquire(t.Context(), "a", &QueueWaitBudget{})
	if err != nil || name != "b" {
		t.Fatal(name, err)
	}

	assignment.Release()
	health.set("b", false)

	if _, _, err := r.Acquire(t.Context(), "a", &QueueWaitBudget{}); !errors.Is(err, ErrNoBackend) {
		t.Fatal("excluded target reused", err)
	}
}

// TestRoutingHealthLoss checks waiters wake without releasing or canceling an active assignment.
func TestRoutingHealthLoss(t *testing.T) {
	for _, name := range []string{"a", "b"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, health := newTestRouter(t, 1)

				other := "a"
				if name == "a" {
					other = "b"
				}

				health.set(other, false)

				_, active, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
				if err != nil {
					t.Fatal(err)
				}
				defer active.Release()

				done := make(chan error, 1)

				go func() {
					_, assignment, err := r.Acquire(t.Context(), "", &QueueWaitBudget{})
					if assignment != nil {
						assignment.Release()
					}

					done <- err
				}()

				synctest.Wait()
				health.set(name, false)

				if err := <-done; !errors.Is(err, ErrBackendUnavailable) {
					t.Fatal("health loss did not interrupt queue", err)
				}

				index := 0
				if name == "b" {
					index = 1
				}

				if r.assigned[index] != 1 || r.targets[index].Admission.State() != (queue.State{Active: 1}) {
					t.Fatal("active work canceled or waiting capacity leaked")
				}

				active.Release()

				if r.assigned[index] != 0 || r.targets[index].Admission.State() != (queue.State{}) {
					t.Fatal("assignment leaked")
				}
			})
		})
	}
}

// TestRoutingWaitBudget checks rerouting shares acquisition time but excludes time spent outside queues.
func TestRoutingWaitBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, health := newTestRouter(t, 1)

		releaseA, err := r.targets[0].Admission.Acquire(t.Context(), queue.WaitOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer releaseA()

		releaseB, err := r.targets[1].Admission.Acquire(t.Context(), queue.WaitOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer releaseB()

		var budget QueueWaitBudget

		done := make(chan error, 1)

		go func() { _, _, err := r.Acquire(t.Context(), "", &budget); done <- err }()

		synctest.Wait()
		time.Sleep(600 * time.Millisecond)
		health.set("a", false)

		if err := <-done; !errors.Is(err, ErrBackendUnavailable) {
			t.Fatal(err)
		}

		time.Sleep(10 * time.Second)

		started := time.Now()

		_, _, err = r.Acquire(t.Context(), "a", &budget)
		if !errors.Is(err, queue.ErrTimeout) || time.Since(started) != 400*time.Millisecond {
			t.Fatal("wait budget reset or included unrelated time", time.Since(started), err)
		}

		if r.assigned[0] != 0 || r.assigned[1] != 0 {
			t.Fatal("budget failure leaked router assignments")
		}
	})
}

// TestPrefixSelection checks that affinity preserves admission and health signals.
func TestPrefixSelection(t *testing.T) {
	prefix := Prefix{Digest: sha256.Sum256([]byte("manual"))}

	for _, tc := range []struct {
		name                      string
		assigned                  int
		excluded                  string
		unhealthy, open, fallback bool
		want                      string
	}{
		{name: "idle despite rotation", want: "a"},
		{name: "first waiter", assigned: 1, want: "a"},
		{name: "backlog", fallback: true, assigned: 2, want: "b"},
		{name: "full", assigned: 3, want: "b"},
		{name: "retry", excluded: "a", want: "b"},
		{name: "unhealthy", unhealthy: true, want: "b"},
		{name: "open circuit", open: true, want: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, health := newTestRouter(t, 2)
			r.assigned[0] = tc.assigned
			r.next = 1
			if tc.unhealthy {
				health.set("a", false)
			}
			if tc.open {
				r.circuits[0].openedUntil = time.Now().Add(time.Hour)
			}

			for range 2 {
				index, lost, err := r.choose(t.Context(), true, tc.excluded, &prefix, time.Now())
				if err != nil || r.targets[index].Name != tc.want {
					t.Fatalf("index = %d, err = %v, want %s", index, err, tc.want)
				}

				if prefix.Preferred == tc.fallback {
					t.Fatalf("preferred = %v, want %v", prefix.Preferred, !tc.fallback)
				}

				_, wantLost := health.Availability(tc.want)
				if lost != wantLost {
					t.Fatalf("wrong health signal for %s", tc.want)
				}
			}
		})
	}
}

// TestPrefixOrderIndependence checks that names determine placement across replicas.
func TestPrefixOrderIndependence(t *testing.T) {
	r, _ := newTestRouter(t, 1)
	reversed, _ := newTestRouter(t, 1)
	reversed.targets[0], reversed.targets[1] = reversed.targets[1], reversed.targets[0]

	seen := make(map[string]bool)
	for i := range 64 {
		prefix := Prefix{Digest: sha256.Sum256(fmt.Appendf(nil, "manual %d", i))}
		a, _, err := r.choose(t.Context(), true, "", &prefix, time.Now())
		if err != nil {
			t.Fatal(err)
		}

		b, _, err := reversed.choose(t.Context(), true, "", &prefix, time.Now())
		if err != nil {
			t.Fatal(err)
		}

		name := r.targets[a].Name
		if name != reversed.targets[b].Name {
			t.Fatalf("prefix %d changed backend after reordering", i)
		}
		seen[name] = true
	}

	if len(seen) != 2 {
		t.Fatalf("distinct prefixes only selected %v", seen)
	}
}

// TestPrefixPrediction follows one slot across replacement, interruptions and recovery.
func TestPrefixPrediction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, health := newTestRouter(t, 1)
		key := sha256.Sum256([]byte("first"))
		other := sha256.Sum256([]byte("other"))
		first := &Prefix{ReuseKey: &key}
		second := &Prefix{ReuseKey: &other}

		acquire := func(p *Prefix, want string) *Assignment {
			t.Helper()
			_, a, err := r.AcquireWithPrefix(t.Context(), "b", &QueueWaitBudget{}, p)
			if err != nil {
				t.Fatal(err)
			}
			if got := a.PrefixPrediction(); got != want {
				t.Fatalf("prediction = %q, want %q", got, want)
			}
			return a
		}
		complete := func(p *Prefix, want string) {
			t.Helper()
			a := acquire(p, want)
			a.RecordOutcome(InferenceSucceeded)
			a.Release()
		}

		complete(first, "unknown")
		complete(first, "match")
		complete(second, "miss")
		complete(first, "miss")
		complete(nil, "")
		complete(first, "unknown")
		acquire(first, "match").Release()
		complete(first, "unknown")

		failed := acquire(first, "match")
		failed.RecordOutcome(InferenceFailed)
		failed.Release()
		complete(first, "unknown")

		time.Sleep(workHistoryTTL)
		complete(first, "unknown")
		health.set("a", false)
		health.set("a", true)
		complete(first, "unknown")

		release, err := r.targets[0].Admission.Acquire(t.Context(), queue.WaitOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = r.AcquireWithPrefix(t.Context(), "b", &QueueWaitBudget{}, second)
		release()
		if !errors.Is(err, queue.ErrTimeout) {
			t.Fatalf("waiting behind occupied slot: %v", err)
		}
		complete(first, "match")

		r.circuitOptions.FailureThreshold = 1
		trip := acquire(first, "match")
		trip.RecordOutcome(InferenceFailed)
		trip.Release()
		time.Sleep(r.circuitOptions.Cooldown)
		complete(first, "unknown")
		complete(first, "unknown")

		running := acquire(first, "match")
		done := make(chan struct{})
		go func() {
			defer close(done)
			synctest.Wait()
			running.RecordOutcome(InferenceSucceeded)
			running.Release()
		}()
		complete(first, "unknown")
		<-done
		complete(first, "match")
	})
}
