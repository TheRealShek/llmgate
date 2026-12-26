package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/therealshek/llmgate/internal/queue"
)

// TestQueuedChatFailover checks a failed assignment moves once without charging it, or rejects cleanly when no alternate can serve.
func TestQueuedChatFailover(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, mode := range []string{"healthy alternate", "all unhealthy", "alternate full", "alternate loses health", "retry disabled", "canceled", "shared attempt budget"} {
			t.Run(fmt.Sprintf("stream=%t/%s", stream, mode), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					attempts := 2
					if mode == "retry disabled" {
						attempts = 1
					}

					upstreamMode := "success"
					if mode == "shared attempt budget" {
						upstreamMode = "both"
					}

					routes, state := failoverGateway(t, upstreamMode, attempts, 2)

					releaseA, err := state.queues["a"].Acquire(t.Context(), queue.WaitOptions{})
					if err != nil {
						t.Fatal(err)
					}
					defer releaseA()

					var releaseB func()
					if mode == "alternate full" || mode == "alternate loses health" {
						releaseB, err = state.queues["b"].Acquire(t.Context(), queue.WaitOptions{})
						if err != nil {
							t.Fatal(err)
						}
						defer releaseB()
					}

					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()

					response := httptest.NewRecorder()

					request := admissionRequest(ctx, stream)
					if stream {
						request.Header.Set("X-Test-Mode", "stream")
					}

					done := make(chan struct{})
					go func() { defer close(done); routes.ServeHTTP(response, request) }()

					synctest.Wait()

					if state.queues["a"].State() != (queue.State{Active: 1, Waiting: 1}) {
						t.Fatal("request did not queue on A")
					}

					var cancelBlocked context.CancelFunc

					var blockedDone chan struct{}

					if mode == "alternate full" {
						blockedCtx, cancel := context.WithCancel(t.Context())

						cancelBlocked = cancel
						defer cancel()

						blockedDone = make(chan struct{})
						go func() {
							defer close(blockedDone)

							release, _ := state.queues["b"].Acquire(blockedCtx, queue.WaitOptions{})
							if release != nil {
								release()
							}
						}()

						synctest.Wait()
					}

					if mode == "canceled" {
						cancel()
					}

					state.setHealth("a", false)

					if mode == "all unhealthy" {
						state.setHealth("b", false)
					}

					if mode == "shared attempt budget" {
						state.setHealth("a", true)
					}

					if mode == "alternate loses health" {
						synctest.Wait()

						if state.queues["b"].State().Waiting != 1 {
							t.Fatal("rerouted request did not join B")
						}

						state.setHealth("b", false)
						state.setHealth("b", true)
					}

					<-done

					wantStatus := http.StatusOK

					switch mode {
					case "all unhealthy", "retry disabled", "alternate loses health":
						wantStatus = http.StatusServiceUnavailable
					case "alternate full":
						wantStatus = http.StatusTooManyRequests
					case "shared attempt budget":
						wantStatus = http.StatusBadGateway
					}

					if mode == "canceled" {
						if response.Body.Len() != 0 {
							t.Fatal("canceled request wrote a response")
						}
					} else if response.Code != wantStatus {
						t.Fatal(response.Code, response.Body.String())
					}

					if mode == "healthy alternate" || mode == "shared attempt budget" {
						if len(state.counts) != 1 || state.counts[0] != "b" || len(state.generation) != 1 || state.generation[0] != "b" {
							t.Fatal("queued A was counted or another generation started", state.counts, state.generation)
						}

						if len(state.reservations) != 1 || len(state.admissions) != 1 || len(state.finals) != 1 || len(state.charges) != 1 {
							t.Fatal("rerouting duplicated accounting")
						}

						if !strings.HasSuffix(state.admissions[0].RequestID, ":attempt-2") || state.admissions[0].Backend != "b" || state.finals[0].Backend != "b" {
							t.Fatal("selection identity did not follow B")
						}
					} else if len(state.counts) != 0 || len(state.reservations) != 0 || len(state.admissions) != 0 {
						t.Fatal("failed queued work reached counting or accounting")
					}

					scrape := httptest.NewRecorder()
					routes.ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/v1/metrics", nil))

					noBackend := 0
					if mode == "all unhealthy" || mode == "retry disabled" || mode == "alternate loses health" {
						noBackend = 1
					}

					if !strings.Contains(scrape.Body.String(), fmt.Sprintf(`gateway_rejected_total{reason="no_backend"} %d`, noBackend)) {
						t.Fatal("reroute counted a duplicate or missing rejection")
					}

					if mode == "alternate full" && !strings.Contains(scrape.Body.String(), `gateway_rejected_total{reason="queue_full"} 1`) {
						t.Fatal("missing final full-queue rejection")
					}

					if cancelBlocked != nil {
						cancelBlocked()
						<-blockedDone
					}

					releaseA()

					if releaseB != nil {
						releaseB()
					}

					for name, q := range state.queues {
						if q.State() != (queue.State{}) {
							t.Fatal("capacity leaked", name, q.State())
						}
					}
				})
			})
		}
	}
}

// TestQueuedChatWaitBudget checks a second queue receives only the first queue's remaining wait time.
func TestQueuedChatWaitBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		routes, state := failoverGateway(t, "success", 2, 2)

		releaseA, err := state.queues["a"].Acquire(t.Context(), queue.WaitOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer releaseA()

		releaseB, err := state.queues["b"].Acquire(t.Context(), queue.WaitOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer releaseB()

		response := httptest.NewRecorder()
		done := make(chan struct{})
		started := time.Now()

		go func() { defer close(done); routes.ServeHTTP(response, admissionRequest(t.Context(), false)) }()

		synctest.Wait()
		time.Sleep(600 * time.Millisecond)
		state.setHealth("a", false)
		synctest.Wait()

		if state.queues["a"].State().Waiting != 0 || state.queues["b"].State().Waiting != 1 {
			t.Fatal("queued assignment was not transferred")
		}

		time.Sleep(399 * time.Millisecond)
		synctest.Wait()

		select {
		case <-done:
			t.Fatal("queue budget expired early")
		default:
		}

		time.Sleep(time.Millisecond)
		<-done

		if time.Since(started) != time.Second || response.Code != 503 || !strings.Contains(response.Body.String(), "queue_timeout") {
			t.Fatal("queue budget was reset", time.Since(started), response.Code, response.Body.String())
		}

		if len(state.counts) != 0 || len(state.admissions) != 0 {
			t.Fatal("expired wait reached admission")
		}

		releaseA()
		releaseB()

		if state.queues["a"].State() != (queue.State{}) || state.queues["b"].State() != (queue.State{}) {
			t.Fatal("queue budget leaked slots")
		}
	})
}

// TestQueuedChatFailoverHTTP checks a real authenticated HTTP client receives B's JSON/SSE response after A loses health.
func TestQueuedChatFailoverHTTP(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			routes, state := failoverGateway(t, "success", 2, 2)

			releaseA, err := state.queues["a"].Acquire(t.Context(), queue.WaitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer releaseA()

			server := httptest.NewServer(routes)
			defer server.Close()

			request := admissionRequest(t.Context(), stream)
			request.URL.Scheme = "http"
			request.URL.Host = strings.TrimPrefix(server.URL, "http://")

			request.RequestURI = ""
			if stream {
				request.Header.Set("X-Test-Mode", "stream")
			}

			done := make(chan error, 1)

			go func() {
				response, err := authenticatedClient(server).Do(request)
				if err != nil {
					done <- err
					return
				}

				body, readErr := io.ReadAll(response.Body)
				_ = response.Body.Close()

				if readErr != nil {
					done <- readErr
					return
				}

				if response.StatusCode != 200 || (stream && !strings.Contains(string(body), "data: [DONE]")) {
					done <- fmt.Errorf("unexpected response status %d", response.StatusCode)
					return
				}

				done <- nil
			}()

			waitAdmissionState(t, state.queues["a"], queue.State{Active: 1, Waiting: 1})
			state.setHealth("a", false)

			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("HTTP request stayed on failed backend")
			}

			deadline := time.NewTimer(time.Second)
			defer deadline.Stop()

			poll := time.NewTicker(time.Millisecond)
			defer poll.Stop()

			for {
				state.mu.Lock()
				complete := len(state.finals) == 1
				state.mu.Unlock()

				if complete {
					break
				}

				select {
				case <-poll.C:
				case <-deadline.C:
					t.Fatal("final accounting missing")
				}
			}

			state.mu.Lock()
			if len(state.generation) != 1 || state.generation[0] != "b" || len(state.admissions) != 1 || state.admissions[0].Backend != "b" {
				t.Error("HTTP reroute identity mismatch")
			}
			state.mu.Unlock()
			releaseA()
			waitAdmissionState(t, state.queues["a"], queue.State{})
			waitAdmissionState(t, state.queues["b"], queue.State{})
		})
	}
}

// TestQueueBudgetExcludesGeneration checks a long first inference attempt does not expire the alternate's unused queue budget.
func TestQueueBudgetExcludesGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		routes, state := failoverGateway(t, "slow timeout", 2, 2)
		response := httptest.NewRecorder()
		started := time.Now()

		routes.ServeHTTP(response, admissionRequest(t.Context(), false))

		if response.Code != http.StatusOK || time.Since(started) != time.Second {
			t.Fatal("generation time consumed the queue budget", response.Code, time.Since(started))
		}

		if len(state.generation) != 2 || state.generation[0] != "a" || state.generation[1] != "b" || len(state.admissions) != 2 {
			t.Fatal("generation retry failed to use the alternate")
		}
	})
}

// TestGrantedWaiterBackendDeath checks a dead backend's slot can grant before health detection without stranding queued work.
func TestGrantedWaiterBackendDeath(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				routes, state := failoverGateway(t, "counting connection lost", 2, 2)

				release, err := state.queues["a"].Acquire(t.Context(), queue.WaitOptions{})
				if err != nil {
					t.Fatal(err)
				}

				response := httptest.NewRecorder()

				request := admissionRequest(t.Context(), stream)
				if stream {
					request.Header.Set("X-Test-Mode", "stream")
				}

				done := make(chan struct{})
				go func() { defer close(done); routes.ServeHTTP(response, request) }()

				synctest.Wait()

				if state.queues["a"].State().Waiting != 1 {
					t.Fatal("request was not queued")
				}

				release()
				<-done

				if response.Code != 200 {
					t.Fatalf("granted waiter did not move past dead counting backend: status %d", response.Code)
				}

				if len(state.generation) != 1 || state.generation[0] != "b" || len(state.reservations) != 1 || len(state.admissions) != 1 || state.admissions[0].Backend != "b" {
					t.Fatal("count failure reached generation or duplicated accounting")
				}
			})
		})
	}
}

// TestQueuedSharedQuotaFailure checks a grant followed by shared reservation failure is never retried on another backend.
func TestQueuedSharedQuotaFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		routes, state := failoverGateway(t, "reservation unavailable", 2, 2)

		release, err := state.queues["a"].Acquire(t.Context(), queue.WaitOptions{})
		if err != nil {
			t.Fatal(err)
		}

		response := httptest.NewRecorder()

		done := make(chan struct{})
		go func() { defer close(done); routes.ServeHTTP(response, admissionRequest(t.Context(), false)) }()

		synctest.Wait()
		release()
		<-done

		if response.Code != 503 || state.reserveCalls != 1 || len(state.counts) != 1 || state.counts[0] != "a" || len(state.generation) != 0 || len(state.admissions) != 0 {
			t.Fatal("shared dependency failure was rerouted or generated work")
		}
	})
}

// TestCountingFailoverSelectionLimit checks counting transport failures cannot create a third backend selection.
func TestCountingFailoverSelectionLimit(t *testing.T) {
	routes, state := failoverGateway(t, "both counting connections lost", 2, 3)
	response := httptest.NewRecorder()
	routes.ServeHTTP(response, admissionRequest(t.Context(), false))

	if response.Code != 503 || len(state.counts) != 2 || state.counts[0] != "a" || state.counts[1] != "b" || state.reserveCalls != 0 || len(state.generation) != 0 {
		t.Fatal("counting errors multiplied the backend selection budget")
	}
}
