package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestRunServersShutdown checks that shutdown stops new connections, preserves
// requests that finish in time, and cancels those that exceed the deadline.
func TestRunServersShutdown(t *testing.T) {
	for _, tt := range []struct {
		name    string
		timeout time.Duration
		drain   bool
	}{
		{name: "active request finishes", timeout: 5 * time.Second, drain: true},
		{name: "deadline closes active request", timeout: 50 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}

			t.Cleanup(func() { _ = listener.Close() })

			started := make(chan struct{})
			release := make(chan struct{})
			canceled := make(chan struct{})
			server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(started)

				select {
				case <-release:
					_, _ = w.Write([]byte("finished\n"))
				case <-r.Context().Done():
					close(canceled)
				}
			})}
			shutdownStarted := make(chan struct{})

			server.RegisterOnShutdown(func() { close(shutdownStarted) })

			ctx, cancel := context.WithCancel(t.Context())

			var workers sync.WaitGroup

			t.Cleanup(func() {
				cancel()

				_ = server.Close()

				workers.Wait()
			})

			serverDone := make(chan error, 1)

			workers.Go(func() {
				serverDone <- runServers(ctx, []boundServer{{name: "gateway", server: server, listener: listener}}, tt.timeout, time.Second)
			})

			client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}}
			defer client.CloseIdleConnections()

			type result struct {
				body string
				err  error
			}

			clientDone := make(chan result, 1)

			workers.Go(func() {
				response, err := client.Get("http://" + listener.Addr().String())
				if err != nil {
					clientDone <- result{err: err}
					return
				}
				defer response.Body.Close()

				body, err := io.ReadAll(response.Body)
				clientDone <- result{body: string(body), err: err}
			})

			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("request did not reach the handler")
			}

			cancel()

			select {
			case <-shutdownStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("shutdown did not start")
			}

			connection, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
			if err == nil {
				_ = connection.Close()

				t.Fatal("listener accepted a connection during shutdown")
			}

			if tt.drain {
				select {
				case err := <-serverDone:
					t.Fatalf("server returned before the active request finished: %v", err)
				case <-time.After(25 * time.Millisecond):
				}

				close(release)
			}

			select {
			case err := <-serverDone:
				if tt.drain && err != nil {
					t.Fatalf("shutdown failed: %v", err)
				}

				if !tt.drain && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("shutdown error = %v, want context.DeadlineExceeded", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("server did not return")
			}

			select {
			case got := <-clientDone:
				if tt.drain && (got.err != nil || got.body != "finished\n") {
					t.Fatalf("response = %q, error = %v", got.body, got.err)
				}

				if !tt.drain && got.err == nil {
					t.Fatal("request succeeded after the shutdown deadline")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("client did not return")
			}

			if !tt.drain {
				select {
				case <-canceled:
				case <-time.After(5 * time.Second):
					t.Fatal("closing the connection did not cancel the request context")
				}
			}
		})
	}
}

// TestRunServersListenerFailure checks that serving errors retain their cause so
// callers can distinguish listener failures from normal shutdown.
func TestRunServersListenerFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	err = runServers(t.Context(), []boundServer{{name: "gateway", server: &http.Server{}, listener: listener}}, time.Second, time.Second)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("serve error = %v, want net.ErrClosed", err)
	}
}

// TestListenServersRollback checks failure at either bind leaves no partial listener running.
func TestListenServersRollback(t *testing.T) {
	for _, failed := range []string{"gateway", "admin"} {
		t.Run(failed, func(t *testing.T) {
			occupied, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}

			t.Cleanup(func() { _ = occupied.Close() })

			available, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}

			availableAddr := available.Addr().String()
			if err := available.Close(); err != nil {
				t.Fatal(err)
			}

			servers := []namedServer{
				{name: "gateway", server: &http.Server{Addr: availableAddr}},
				{name: "admin", server: &http.Server{Addr: availableAddr}},
			}
			for _, entry := range servers {
				if entry.name == failed {
					entry.server.Addr = occupied.Addr().String()
				}
			}

			bound, err := listenServers(servers)

			_, bindFailed := errors.AsType[*net.OpError](err)
			if bound != nil || !bindFailed {
				t.Fatalf("partial bind result = %v, error %v", bound, err)
			}

			reopened, err := net.Listen("tcp", availableAddr)
			if err != nil {
				t.Fatalf("partial startup leaked a listener: %v", err)
			}

			_ = reopened.Close()
		})
	}
}

// TestPairedServersShutdown checks both listeners stop and active requests drain or cancel together.
func TestPairedServersShutdown(t *testing.T) {
	for _, drain := range []bool{true, false} {
		name := "shared deadline forces close"
		if drain {
			name = "both requests drain"
		}

		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})

			var (
				servers                     []namedServer
				started, stopping, finished []chan struct{}
			)

			for _, role := range []string{"gateway", "admin"} {
				requestStarted, shutdownStarted, handlerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
				server := &http.Server{Addr: "127.0.0.1:0", Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(requestStarted)
					defer close(handlerDone)

					select {
					case <-release:
						_, _ = io.WriteString(w, "finished")
					case <-r.Context().Done():
					}
				})}
				server.RegisterOnShutdown(func() { close(shutdownStarted) })
				servers = append(servers, namedServer{name: role, server: server})
				started = append(started, requestStarted)
				stopping = append(stopping, shutdownStarted)
				finished = append(finished, handlerDone)
			}

			bound, err := listenServers(servers)
			if err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithCancel(t.Context())

			var workers sync.WaitGroup

			t.Cleanup(func() {
				cancel()

				for _, entry := range bound {
					_ = entry.server.Close()
					_ = entry.listener.Close()
				}

				workers.Wait()
			})

			timeout := 100 * time.Millisecond
			if drain {
				timeout = 5 * time.Second
			}

			done := make(chan error, 1)

			workers.Go(func() { done <- runServers(ctx, bound, timeout, time.Second) })

			client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}}
			t.Cleanup(client.CloseIdleConnections)

			responses := make(chan error, len(bound))
			for _, entry := range bound {
				workers.Go(func() {
					response, err := client.Get("http://" + entry.listener.Addr().String())
					if err == nil {
						_, err = io.Copy(io.Discard, response.Body)
						_ = response.Body.Close()
					}

					responses <- err
				})
			}

			for _, event := range started {
				select {
				case <-event:
				case <-time.After(5 * time.Second):
					t.Fatal("request did not start")
				}
			}

			cancel()

			for _, event := range stopping {
				select {
				case <-event:
				case <-time.After(5 * time.Second):
					t.Fatal("peer shutdown did not start concurrently")
				}
			}

			for _, entry := range bound {
				conn, err := net.DialTimeout("tcp", entry.listener.Addr().String(), time.Second)
				if err == nil {
					_ = conn.Close()

					t.Fatal("listener still accepts during drain")
				}
			}

			if drain {
				close(release)
			}

			select {
			case err := <-done:
				if drain && err != nil {
					t.Fatal(err)
				}

				if !drain && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("shutdown error = %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("paired shutdown exceeded its bound")
			}

			for _, event := range finished {
				select {
				case <-event:
				case <-time.After(5 * time.Second):
					t.Fatal("handler did not stop")
				}
			}

			for range bound {
				err := <-responses
				if drain && err != nil {
					t.Fatal(err)
				}

				if !drain && err == nil {
					t.Fatal("request survived forced close")
				}
			}
		})
	}
}

// TestServerFailureStopsPeer checks either listener failure stops the other and retains its cause.
func TestServerFailureStopsPeer(t *testing.T) {
	for _, failed := range []string{"gateway", "admin"} {
		t.Run(failed, func(t *testing.T) {
			bound, err := listenServers([]namedServer{
				{name: "gateway", server: &http.Server{Addr: "127.0.0.1:0"}},
				{name: "admin", server: &http.Server{Addr: "127.0.0.1:0"}},
			})
			if err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithCancel(t.Context())

			var workers sync.WaitGroup

			t.Cleanup(func() {
				cancel()

				for _, entry := range bound {
					_ = entry.server.Close()
					_ = entry.listener.Close()
				}

				workers.Wait()
			})

			done := make(chan error, 1)

			workers.Go(func() { done <- runServers(ctx, bound, time.Second, time.Second) })

			for _, entry := range bound {
				if entry.name == failed {
					_ = entry.listener.Close()
				}
			}

			select {
			case err := <-done:
				if !errors.Is(err, net.ErrClosed) {
					t.Fatalf("listener cause lost: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("peer was left running")
			}

			for _, entry := range bound {
				conn, err := net.DialTimeout("tcp", entry.listener.Addr().String(), time.Second)
				if err == nil {
					_ = conn.Close()

					t.Fatal("peer still listening after failure")
				}
			}
		})
	}
}

// TestForcedShutdownWaitsForAccounting checks both listeners finish deferred work before dependencies can close.
func TestForcedShutdownWaitsForAccounting(t *testing.T) {
	started := make(chan struct{}, 3)
	finalizing := make(chan struct{}, 3)
	release := make(chan struct{})
	releaseCleanup := sync.OnceFunc(func() { close(release) })

	var finished atomic.Int32

	handler := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		defer func() {
			finalizing <- struct{}{}

			<-release
			finished.Add(1)
		}()

		started <- struct{}{}

		<-r.Context().Done()
	})

	bound, err := listenServers([]namedServer{
		{name: "gateway", server: &http.Server{Addr: "127.0.0.1:0", Handler: handler}},
		{name: "admin", server: &http.Server{Addr: "127.0.0.1:0", Handler: handler}},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())

	var workers sync.WaitGroup

	t.Cleanup(func() {
		cancel()
		releaseCleanup()

		for _, entry := range bound {
			_ = entry.server.Close()
			_ = entry.listener.Close()
		}

		workers.Wait()
	})

	done := make(chan error, 1)

	workers.Go(func() { done <- runServers(ctx, bound, 50*time.Millisecond, time.Second) })

	for i := range 3 {
		workers.Go(func() {
			response, err := http.Get("http://" + bound[i%len(bound)].listener.Addr().String())
			if err == nil {
				_ = response.Body.Close()
			}
		})
	}

	for range 3 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("request did not enter its handler")
		}
	}

	cancel()

	for range 3 {
		select {
		case <-finalizing:
		case <-time.After(5 * time.Second):
			t.Fatal("forced close did not start accounting")
		}
	}

	var runErr error

	early := false

	select {
	case runErr = <-done:
		early = true

		t.Error("shutdown returned while request accounting was still running")
	case <-time.After(25 * time.Millisecond):
	}

	releaseCleanup()

	if !early {
		select {
		case runErr = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("shutdown did not finish after accounting")
		}
	}

	if !errors.Is(runErr, context.DeadlineExceeded) {
		t.Error("forced shutdown lost its deadline error", runErr)
	}

	if finished.Load() != 3 {
		t.Error("shutdown did not join all request finalizers", finished.Load())
	}
}

// TestRequestDrainAdmission checks closing admission cannot miss concurrent registrations or waiters.
func TestRequestDrainAdmission(t *testing.T) {
	drain := &requestDrain{done: make(chan struct{})}

	var accepted atomic.Int32

	handler := drain.track(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		accepted.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	begin := make(chan struct{})

	var (
		workers   sync.WaitGroup
		responses atomic.Int32
	)

	for range 64 {
		workers.Go(func() {
			<-begin

			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))

			if w.Code == http.StatusNoContent {
				responses.Add(1)
			} else if w.Code != http.StatusServiceUnavailable {
				t.Error("unexpected draining response", w.Code)
			}
		})
	}

	workers.Go(func() {
		<-begin
		drain.stop()
	})

	close(begin)
	workers.Wait()
	drain.stop()

	if drain.count() != 0 || accepted.Load() != responses.Load() {
		t.Fatal("concurrent admission lost request ownership")
	}

	select {
	case <-drain.done:
	default:
		t.Fatal("drained requests did not signal completion")
	}

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))

	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "server_shutting_down") {
		t.Fatal("closed admission did not use the shared error format", w.Code)
	}
}

// TestRequestDrainPanic checks abort panics still escape after request ownership is released.
func TestRequestDrainPanic(t *testing.T) {
	drain := &requestDrain{done: make(chan struct{})}
	handler := drain.track(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))

	var got any

	func() {
		defer func() { got = recover() }()

		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}()

	drain.stop()

	if got != http.ErrAbortHandler || drain.count() != 0 {
		t.Fatal("abort panic was swallowed or retained an active request", got)
	}

	select {
	case <-drain.done:
	default:
		t.Fatal("panic prevented request cleanup")
	}
}

// TestRequestCleanupDeadline checks a stuck finalizer cannot hold shutdown open indefinitely.
func TestRequestCleanupDeadline(t *testing.T) {
	started := make(chan struct{})
	finished := make(chan struct{})
	release := make(chan struct{})
	releaseCleanup := sync.OnceFunc(func() { close(release) })
	server := &http.Server{Addr: "127.0.0.1:0", Handler: http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		defer close(finished)

		close(started)
		<-r.Context().Done()
		<-release
	})}

	bound, err := listenServers([]namedServer{{name: "gateway", server: server}})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())

	var workers sync.WaitGroup

	t.Cleanup(func() {
		cancel()
		releaseCleanup()

		_ = server.Close()

		workers.Wait()

		select {
		case <-finished:
		case <-time.After(time.Second):
			t.Error("test finalizer did not exit")
		}
	})

	done := make(chan error, 1)

	workers.Go(func() { done <- runServers(ctx, bound, 25*time.Millisecond, 25*time.Millisecond) })
	workers.Go(func() {
		response, err := http.Get("http://" + bound[0].listener.Addr().String())
		if err == nil {
			_ = response.Body.Close()
		}
	})

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not enter handler")
	}

	cancel()

	select {
	case err := <-done:
		cleanup, ok := errors.AsType[*requestCleanupError](err)
		if !ok || cleanup.active != 1 || !errors.Is(cleanup, context.DeadlineExceeded) {
			t.Fatal("missing bounded cleanup failure", err)
		}
	case <-time.After(time.Second):
		t.Fatal("stuck accounting prevented bounded shutdown")
	}
}
