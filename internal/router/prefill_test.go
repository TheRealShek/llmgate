package router

import (
	"crypto/sha256"
	"testing"
	"testing/synctest"
	"time"
)

func TestIdleMargin(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		wait, prefill, idle, budget time.Duration
		want                        string
	}{
		{"slightly faster", 75, 20, 100, 200, "idle"},
		{"just below margin", 61, 20, 100, 200, "idle"},
		{"exact margin", 60, 20, 100, 200, "wait"},
		{"clear advantage", 55, 20, 100, 200, "wait"},
		{"tie", 80, 20, 100, 200, "idle"},
		{"slower", 120, 20, 100, 200, "idle"},
		{"budget exhausted", 30, 20, 100, 30, "budget"},
		{"no queue forecast", 0, 20, 100, 200, "unknown"},
		{"no prefill forecast", 30, 0, 100, 200, "unknown"},
		{"no idle forecast", 30, 20, 0, 200, "unknown"},
		{"fractional cutoff", 61, 20, 101, 200, "idle"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := compareIdle(tc.wait, tc.prefill, tc.idle, tc.budget); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestPrefillHistory(t *testing.T) {
	now := time.Now()
	prompt := Prompt{Bytes: 1000}
	var work slotWork
	for i, d := range []time.Duration{20, 22, 600, 1, 1, 1, 1} {
		work.history[i] = workSample{finished: now, prefill: prefillSample{prompt: prompt, duration: d * time.Millisecond, highReuse: true}}
	}
	work.history[3].prefill.highReuse = false
	work.history[4].prefill.prompt.Bytes = 1251
	work.history[5].prefill.prompt.Scope[0] = 1
	work.history[6].finished = now.Add(-workHistoryTTL)
	if got := work.prefill(prompt, true, now); got != 22*time.Millisecond {
		t.Fatal("median included incomparable samples", got)
	}
	work.history[0].prefill.prompt.Bytes = 749
	if got := work.prefill(prompt, true, now); got != 0 {
		t.Fatal("sparse history", got)
	}
}

// TestShadowChoice holds the favorite while an idle replica has a different prefix.
// Both recommendations must leave the live request waiting on A.
func TestShadowChoice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, health := newTestRouter(t, 2)
		key := sha256.Sum256([]byte("manual"))
		other := sha256.Sum256([]byte("other"))
		p := &Prefix{Digest: key, ReuseKey: &key, Prompt: Prompt{Bytes: 1000}}
		cold := &Prefix{Digest: other, ReuseKey: &other, Prompt: p.Prompt}
		acquire := func(prefix *Prefix, exclude string) *Assignment {
			t.Helper()
			_, a, err := r.AcquireWithPrefix(t.Context(), exclude, &QueueWaitBudget{}, prefix)
			if err != nil {
				t.Fatal(err)
			}
			return a
		}
		for range minPrefillSamples {
			a := acquire(p, "b")
			time.Sleep(100 * time.Millisecond)
			a.RecordPrefill(20*time.Millisecond, true)
			a.RecordOutcome(InferenceSucceeded)
			a.Release()
			b := acquire(cold, "a")
			time.Sleep(110 * time.Millisecond)
			b.RecordPrefill(100*time.Millisecond, false)
			b.RecordOutcome(InferenceSucceeded)
			b.Release()
		}
		check := func(elapsed time.Duration, want string) {
			t.Helper()
			busy := acquire(p, "b")
			time.Sleep(elapsed)
			done := make(chan struct{})
			go func() {
				defer close(done)
				synctest.Wait()
				time.Sleep(100*time.Millisecond - elapsed)
				busy.RecordPrefill(20*time.Millisecond, true)
				busy.RecordOutcome(InferenceSucceeded)
				busy.Release()
			}()
			a := acquire(p, "")
			<-done
			defer a.Release()
			predicted, decision := a.Forecast()
			if a.index != 0 || !p.Preferred || a.PrefixPrediction() != "unknown" || predicted != 20*time.Millisecond || decision != want {
				t.Fatalf("index=%d prediction=%s prefill=%v decision=%q want %q", a.index, a.PrefixPrediction(), predicted, decision, want)
			}
		}
		check(25*time.Millisecond, "idle")
		check(45*time.Millisecond, "wait")
		health.set("b", false)
		health.set("b", true)
		check(45*time.Millisecond, "unknown")
	})
}
