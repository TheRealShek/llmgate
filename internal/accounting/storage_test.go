package accounting

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/therealshek/llmgate/internal/store"
)

func TestStorageGuardModelsHEAD(t *testing.T) {
	q := new(Queue)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	handler := q.Protect(mux)

	for _, ready := range []bool{false, true} {
		q.storageReady.Store(ready)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodHead, "/v1/models", nil))

		want := http.StatusServiceUnavailable
		if ready {
			want = http.StatusNoContent
		}
		if w.Code != want {
			t.Fatalf("ready=%t: HEAD models returned %d, want %d", ready, w.Code, want)
		}
	}
}

// TestStorageBudget checks exhaustion stops protected traffic before Redis credits and retains final-write headroom.
func TestStorageBudget(t *testing.T) {
	q := openQueue(t, sinkFunc(func(context.Context, []store.AccountingRecord) error { return nil }))

	var canceled atomic.Bool

	a, u := queueRecord("storage-budget")
	if err := q.RecordAdmission(t.Context(), a, func() { canceled.Store(true) }); err != nil {
		t.Fatal(err)
	}

	if err := q.checkStorage(t.Context()); err != nil {
		t.Fatal(err)
	}

	q.options.MaxAOFBytes = q.maxMemory + int64(q.options.MaxPending)*4*slotBytes + q.aofBytes.Load()
	if err := q.checkStorage(t.Context()); !errors.Is(err, ErrStorageFull) || !canceled.Load() {
		t.Fatal("storage boundary did not shed work", err)
	}

	calls := 0
	handler := q.Protect(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls++; w.WriteHeader(200) }))

	for _, path := range []string{"/v1/chat/completions", "/v1/models", "/v1/healthz"} {
		method := http.MethodGet
		if path == "/v1/chat/completions" {
			method = http.MethodPost
		}

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(method, path, nil))

		want := 503
		if path == "/v1/healthz" {
			want = 200
		}

		if w.Code != want {
			t.Fatal(path, w.Code)
		}
	}

	if calls != 1 {
		t.Fatal("protected work crossed the storage guard", calls)
	}

	owner := q.currentOwner()
	before, err := q.client.ZScore(t.Context(), q.keys[4], owner).Result()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.maintainOwnership(ctx)
	}()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(q.options.LeaseTimeout)
	for {
		score, err := q.client.ZScore(t.Context(), q.keys[4], owner).Result()
		if err != nil || time.Now().After(deadline) {
			t.Fatal("storage pressure blocked renewal", err)
		}
		if score > before {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	failed, stop := context.WithCancel(t.Context())
	stop()
	if err := q.RecordUsage(failed, u); !errors.Is(err, ErrUnavailable) {
		t.Fatal("expected final write failure", err)
	}

	if _, err := q.Flush(t.Context()); !errors.Is(err, ErrStorageFull) {
		t.Fatal("retry reopened admission", err)
	}
	if final, err := q.client.HGet(t.Context(), q.keys[0], "f:"+a.RequestID).Result(); err != nil || final == emptyFinal {
		t.Fatal("storage guard consumed final-result headroom", err)
	}

	q.options.MaxAOFBytes = 256 << 20
	if _, err := q.Flush(t.Context()); err != nil || !q.StorageReady() {
		t.Fatal("storage recovery did not resume delivery", err)
	}
}
