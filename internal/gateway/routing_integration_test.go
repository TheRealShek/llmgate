package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/therealshek/llmgate/internal/backend"
	"github.com/therealshek/llmgate/internal/metrics"
	"github.com/therealshek/llmgate/internal/proxy"
	"github.com/therealshek/llmgate/internal/queue"
	"github.com/therealshek/llmgate/internal/quota"
	"github.com/therealshek/llmgate/internal/store"
	"github.com/therealshek/llmgate/internal/trace"
	"github.com/therealshek/llmgate/internal/usage"
)

// TestRoutedChatFlow checks two real HTTP targets keep counting, inference,
// durable identities, and metrics aligned for JSON and SSE, including health loss.
func TestRoutedChatFlow(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			transport := http.DefaultTransport.(*http.Transport).Clone()
			defer transport.CloseIdleConnections()

			entered := make(chan string, 2)
			allow := make(chan struct{})
			finals := make(chan store.Usage, 2)

			var targets []backend.Target

			var backends []Backend

			queues := map[string]*queue.Queue{}
			health := map[string]*atomic.Bool{}

			for i, name := range []string{"a", "b"} {
				prompt := 3 + i*2
				healthy := &atomic.Bool{}
				healthy.Store(true)
				health[name] = healthy

				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("Authorization") != "" {
						t.Error("gateway key forwarded")
					}
					defer r.Body.Close()

					w.Header().Set("Content-Type", "application/json")

					switch r.URL.Path {
					case "/health":
						if !healthy.Load() {
							w.WriteHeader(http.StatusServiceUnavailable)
						}
					case "/apply-template":
						_, _ = io.WriteString(w, fmt.Sprintf(`{"prompt":%q}`, name))
					case "/tokenize":
						var body struct {
							Content string `json:"content"`
						}
						if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Content != name {
							t.Error("counting crossed targets", body, err)
						}

						_ = json.NewEncoder(w).Encode(map[string]any{"tokens": make([]int, prompt)})
					case "/v1/models":
						_, _ = io.WriteString(w, `{"data":[]}`)
					case "/v1/chat/completions":
						_, _ = io.Copy(io.Discard, r.Body)

						entered <- name

						select {
						case <-allow:
						case <-r.Context().Done():
							return
						}

						timings := ""
						if name == "a" {
							timings = `,"timings":{"prompt_n":1,"cache_n":2,"predicted_n":1,"prompt_ms":125,"predicted_ms":250}`
						}

						payload := fmt.Sprintf(
							`{"backend":%q,"usage":{"prompt_tokens":%d,"completion_tokens":1}%s}`,
							name, prompt, timings,
						)

						if stream {
							w.Header().Set("Content-Type", "text/event-stream")
							_, _ = fmt.Fprintf(w, "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n", payload, payload)
							w.(http.Flusher).Flush()
						} else {
							_, _ = io.WriteString(w, payload)
						}
					default:
						t.Error("unexpected upstream path", r.URL.Path)
						w.WriteHeader(http.StatusNotFound)
					}
				}))
				defer server.Close()

				target, err := url.Parse(server.URL)
				if err != nil {
					t.Fatal(err)
				}

				admission := integrationQueue(t, queue.Options{Slots: 1, Capacity: 0, WaitTimeout: time.Second})
				queues[name] = admission
				counter := quota.NewCounter(target, transport, 4096)
				reservations := accountingReservations{settle: func(context.Context, quota.Reservation, int64) error { return nil }}
				recorder := usage.NewRecorder(usage.Options{
					Store:        captureUsage(func(_ context.Context, record store.Usage) error { finals <- record; return nil }),
					Backend:      name,
					WriteTimeout: time.Second,
					MaxBytes:     4096,
				})
				targets = append(targets, backend.Target{Name: name, URL: target})
				backends = append(backends, Backend{
					Name: name, Admission: admission, Usage: recorder,
					Quota:        quota.NewLimiter(counter, reservations, quota.Options{CountTimeout: time.Second, RedisTimeout: time.Second}),
					NonStreaming: proxy.NewNonStreamingHandler(target, transport, time.Second*5),
					Streaming:    proxy.NewStreamingHandler(target, transport, time.Second*5),
				})
			}

			registry, err := backend.NewRegistry(targets, transport, backend.HealthOptions{
				Interval: 5 * time.Millisecond, Timeout: time.Second, Failures: 1, Successes: 1,
			})
			if err != nil {
				t.Fatal(err)
			}

			healthCtx, stopHealth := context.WithCancel(ctx)

			healthDone := make(chan struct{})
			go func() { defer close(healthDone); registry.Run(healthCtx) }()

			defer func() { stopHealth(); <-healthDone }()

			waitRoutedHealth(t, registry, true)

			m := metrics.New(metrics.Options{
				Backends: queues, Health: registry, MaxScrapes: 2, ScrapeTimeout: time.Second,
			})
			options := HandlerOptions{
				Backends:       backends,
				Health:         registry,
				Readiness:      backend.NewReadinessHandler(registry),
				Metrics:        m,
				Authentication: testAuthenticator(),
				RequestLimits:  testRequestLimits(),
				Limits:         ChatLimits{MaxBodyBytes: 4096, MaxTokens: 8},
			}
			handler := m.Observe(NewHandler(options))
			checkBackendHealth(t, handler, 1, 1)

			readyInitial := httptest.NewRecorder()
			handler.ServeHTTP(readyInitial, httptest.NewRequest(http.MethodGet, "/v1/readyz", nil))

			if readyInitial.Code != http.StatusOK {
				t.Fatal("healthy readiness failed")
			}

			done := make(chan *httptest.ResponseRecorder, 2)

			var requests sync.WaitGroup

			defer func() { cancel(); requests.Wait() }()

			for _, want := range []string{"a", "b"} {
				requests.Go(func() {
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, admissionRequest(ctx, stream))

					done <- w
				})

				select {
				case got := <-entered:
					if got != want {
						t.Fatalf("selected %s, want %s", got, want)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("inference did not start")
				}
			}

			full := httptest.NewRecorder()
			handler.ServeHTTP(full, admissionRequest(ctx, stream))

			if full.Code != http.StatusTooManyRequests || full.Header().Get("Retry-After") != "1" {
				t.Fatal("saturation", full.Code, full.Body.String())
			}

			modelList := httptest.NewRecorder()
			handler.ServeHTTP(modelList, authenticatedRequest(http.MethodGet, "/v1/models", nil))

			if modelList.Code != http.StatusOK {
				t.Fatal("model listing blocked by inference", modelList.Code)
			}

			close(allow)

			for range 2 {
				select {
				case w := <-done:
					if w.Code != http.StatusOK {
						t.Fatal(w.Code, w.Body.String())
					}
				case <-time.After(2 * time.Second):
					t.Fatal("inference did not finish")
				}
			}

			for range 2 {
				final := <-finals
				if final.Status != store.UsageCompleted || final.PromptTokens == nil || *final.PromptTokens != map[string]int64{"a": 3, "b": 5}[final.Backend] {
					t.Fatal("final usage identity mismatch", final)
				}
			}

			data := scrapeAdmissionMetrics(t, handler)
			for family, expected := range map[string]map[string]float64{
				"gateway_tokens_total":         {"a/prompt": 3, "a/completion": 1, "b/prompt": 5, "b/completion": 1},
				"gateway_engine_tokens_total":  {"a/evaluated": 1, "a/cached": 2, "a/generated": 1},
				"gateway_engine_seconds_total": {"a/prefill": 0.125, "a/decode": 0.25},
				"gateway_engine_samples_total": {"a/observed": 1, "b/unavailable": 1},
			} {
				for _, sample := range data[family].GetMetric() {
					key := sample.Label[0].GetValue() + "/" + sample.Label[1].GetValue()
					if sample.GetCounter().GetValue() != expected[key] {
						t.Errorf("%s %s = %v, want %v", family, key, sample.GetCounter().GetValue(), expected[key])
					}
					delete(expected, key)
				}
				if len(expected) != 0 {
					t.Errorf("%s missing %v", family, expected)
				}
			}

			for _, sample := range data["gateway_active_streams"].GetMetric() {
				if sample.GetGauge().GetValue() != 0 {
					t.Fatal("stream gauge leaked", sample)
				}
			}

			for _, sample := range data["gateway_queue_wait_seconds"].GetMetric() {
				if sample.GetHistogram().GetSampleCount() != 1 {
					t.Fatal("wait attributed to wrong target", sample)
				}
			}

			for _, sample := range data["gateway_ttft_seconds"].GetMetric() {
				want := uint64(0)
				if stream {
					want = 1
				}

				if sample.GetHistogram().GetSampleCount() != want {
					t.Fatal("TTFT attributed to wrong target", sample)
				}
			}

			for _, state := range queues {
				if state.State() != (queue.State{}) {
					t.Fatal("inference capacity leaked")
				}
			}

			checkPrefixMetrics(t, handler, 0, 0)

			options.PrefixAffinity = true
			affinity := trace.Wrap(m.Observe(NewHandler(options)), "viewer")
			viewer := httptest.NewServer(affinity)
			defer viewer.Close()
			for _, tc := range []struct{ letter, suffix, want, prediction string }{
				{"a", "bin 12", "a", "unknown"},
				{"a", "bin 35", "a", "match"},
				{"a", "bin 36", "a", "match"},
				{"a", "bin 37", "a", "match"},
				{"b", "bin 35", "b", "unknown"},
			} {
				req := prefixRequest(ctx, stream, tc.letter, tc.suffix)
				w := checkRoutingTrace(t, viewer, req, tc.want, tc.prediction)
				if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"backend":"`+tc.want+`"`) {
					t.Fatal(w.Code, w.Body.String())
				}

				if got, final := <-entered, <-finals; got != tc.want || final.Backend != tc.want || final.Status != store.UsageCompleted {
					t.Fatal("affinity crossed backends")
				}
			}

			checkPrefixMetrics(t, affinity, 5, 0)
			estimates := scrapeAdmissionMetrics(t, affinity)["gateway_prefill_estimate_seconds"].GetMetric()
			if len(estimates) != 3 {
				t.Fatal("missing prefill calibration", estimates)
			}
			for _, m := range estimates {
				want := 0.125
				if m.Label[1].GetValue() == "absolute_error" {
					want = 0
				}
				if m.GetHistogram().GetSampleCount() != 1 || m.GetHistogram().GetSampleSum() != want {
					t.Fatal("unexpected prefill time", m)
				}
			}
			predictions := scrapeAdmissionMetrics(t, affinity)["gateway_prefix_prediction_total"].GetMetric()
			want := map[string]float64{"a/unknown/high": 1, "a/match/high": 3, "b/unknown/unavailable": 1}
			for _, sample := range predictions {
				key := sample.Label[0].GetValue() + "/" + sample.Label[1].GetValue() + "/" + sample.Label[2].GetValue()
				if want[key] == 0 || sample.GetCounter().GetValue() != want[key] {
					t.Fatalf("unexpected prediction %v", sample)
				}
				delete(want, key)
			}
			if len(want) > 0 {
				t.Fatal("missing predictions", want)
			}

			_, lost := registry.Availability("a")
			health["a"].Store(false)

			select {
			case <-lost:
			case <-time.After(2 * time.Second):
				t.Fatal("backend a stayed healthy")
			}

			checkBackendHealth(t, handler, 0, 1)

			health["b"].Store(false)
			waitRoutedHealth(t, registry, false)
			checkBackendHealth(t, handler, 0, 0)

			unavailable := httptest.NewRecorder()
			handler.ServeHTTP(unavailable, admissionRequest(ctx, stream))

			if unavailable.Code != http.StatusServiceUnavailable {
				t.Fatal("unhealthy routing admitted inference", unavailable.Code)
			}

			ready := httptest.NewRecorder()
			handler.ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/v1/readyz", nil))

			if ready.Code != http.StatusServiceUnavailable {
				t.Fatal("readiness disagrees with router")
			}

			health["a"].Store(true)
			health["b"].Store(true)
			waitRoutedHealth(t, registry, true)
			checkBackendHealth(t, handler, 1, 1)
		})
	}
}

// checkBackendHealth verifies the same metrics endpoint tracks each backend independently.
func checkBackendHealth(t *testing.T, handler http.Handler, a, b float64) {
	t.Helper()

	samples := scrapeAdmissionMetrics(t, handler)["gateway_backend_healthy"].GetMetric()
	want := map[string]float64{"a": a, "b": b}
	if len(samples) != len(want) {
		t.Fatalf("expected two backend health gauges, got %v", samples)
	}

	for _, sample := range samples {
		name := sample.GetLabel()[0].GetValue()
		if value, ok := want[name]; !ok || sample.GetGauge().GetValue() != value {
			t.Fatalf("unexpected backend health %v, want %v", sample, want)
		}
	}
}

func waitRoutedHealth(t *testing.T, registry *backend.Registry, want bool) {
	t.Helper()

	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for {
		matched := true
		for _, state := range registry.States() {
			matched = matched && state.Healthy == want
		}

		if matched {
			return
		}

		select {
		case <-deadline.C:
			t.Fatal("backend health did not converge")
		case <-ticker.C:
		}
	}
}

// checkRoutingTrace subscribes before chat and checks predictions against the final engine report.
func checkRoutingTrace(
	t *testing.T, viewer *httptest.Server, req *http.Request, backend, prediction string,
) *httptest.ResponseRecorder {
	t.Helper()

	ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
	defer cancel()
	sub, err := http.NewRequestWithContext(ctx, http.MethodGet, viewer.URL+"/v1/trace", nil)
	if err != nil {
		t.Fatal(err)
	}
	sub.Header.Set("Authorization", "Bearer viewer")
	res, err := viewer.Client().Do(sub)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	scanner := bufio.NewScanner(res.Body)
	var ready trace.Event
	if !scanner.Scan() || json.Unmarshal([]byte(strings.TrimPrefix(scanner.Text(), "data: ")), &ready) != nil || ready.Stage != "ready" {
		t.Fatal("missing trace ticket")
	}
	req.Header.Set("X-Trace-Ticket", ready.Detail)
	w := httptest.NewRecorder()
	viewer.Config.Handler.ServeHTTP(w, req)

	var stages []string
	for scanner.Scan() {
		if scanner.Text() == "" {
			continue
		}
		var e trace.Event
		if err := json.Unmarshal([]byte(strings.TrimPrefix(scanner.Text(), "data: ")), &e); err != nil {
			t.Fatal(err)
		}
		switch e.Stage {
		case "prefix":
			if e.Detail != "hashed" || e.Value != 512 {
				t.Fatal(e)
			}
		case "candidate":
			if e.Backend != backend {
				continue
			}
			if e.Prediction != prediction {
				t.Fatal(e)
			}
		case "select":
			if e.Detail != "affinity" || e.Backend != backend {
				t.Fatal(e)
			}
		case "reuse":
			reported := e.Detail == "reported" && e.Value == 2 && e.Extra == 1
			if (backend == "a" && !reported) || (backend == "b" && e.Detail != "unavailable") {
				t.Fatal(e)
			}
		case "prefill_actual":
			if (backend == "a" && e.Value != 125000) || (backend == "b" && e.Value != 0) {
				t.Fatal(e)
			}
		case "prefill", "slot", "release", "end":
		default:
			continue
		}
		stages = append(stages, e.Stage)
	}
	if scanner.Err() != nil || strings.Join(stages, " ") != "prefix candidate select prefill slot release reuse prefill_actual end" {
		t.Fatal(stages, scanner.Err())
	}
	return w
}

func prefixRequest(ctx context.Context, stream bool, letter, suffix string) *http.Request {
	body := fmt.Sprintf(`{"model":"test","messages":[{"role":"system","content":"shared"},{"role":"user","content":%q}],"stream":%t}`, strings.Repeat(letter, 512)+suffix, stream)
	r := authenticatedRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)).WithContext(ctx)
	r.Header.Set("Content-Type", "application/json")

	return r
}

// TestPrefixQueueFallback holds A busy through the gateway so the router sees both assignments.
func TestPrefixQueueFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var targets []Backend
		queues := map[string]*queue.Queue{}
		allow := make(chan struct{})
		for _, name := range []string{"a", "b"} {
			queues[name] = integrationQueue(t, queue.Options{Slots: 1, Capacity: 2, WaitTimeout: time.Second})
			serve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if name == "a" {
					<-allow
				}
				_, _ = fmt.Fprintf(w, `{"backend":%q}`, name)
			})
			targets = append(targets, Backend{Name: name, Admission: queues[name], NonStreaming: serve, Quota: testTokenQuota(), Usage: testUsageRecorder()})
		}

		m := metrics.New(metrics.Options{Backends: queues, MaxScrapes: 1, ScrapeTimeout: time.Second})
		h := m.Observe(NewHandler(HandlerOptions{
			Backends: targets, PrefixAffinity: true, Metrics: m,
			Health:         &failoverState{healthy: map[string]bool{"a": true, "b": true}},
			Authentication: testAuthenticator(), RequestLimits: testRequestLimits(),
			Limits: ChatLimits{MaxBodyBytes: 2048, MaxTokens: 8},
		}))

		traced := trace.Wrap(h, "viewer")
		subscribe := func() (*http.Request, *deliveryDeadlineWriter) {
			t.Helper()
			sub := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/trace", nil)
			sub.Header.Set("Authorization", "Bearer viewer")
			events := &deliveryDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
			go traced.ServeHTTP(events, sub)
			synctest.Wait()

			var ready trace.Event
			data := strings.TrimPrefix(strings.TrimSpace(events.Body.String()), "data: ")
			if err := json.Unmarshal([]byte(data), &ready); err != nil || ready.Stage != "ready" {
				t.Fatal("missing ticket", err)
			}
			req := prefixRequest(t.Context(), false, "a", "question")
			req.Header.Set("X-Trace-Ticket", ready.Detail)
			return req, events
		}

		send := func(req *http.Request) string {
			w := httptest.NewRecorder()
			traced.ServeHTTP(w, req)
			return w.Body.String()
		}

		done := make(chan string, 2)
		go func() { done <- send(prefixRequest(t.Context(), false, "a", "question")) }()
		synctest.Wait()
		waiter, waiting := subscribe()
		go func() { done <- send(waiter) }()
		synctest.Wait()
		if !strings.Contains(waiting.Body.String(), `"stage":"estimate","backend":"a","value":0`) {
			t.Error("missing unavailable wait estimate", waiting.Body.String())
		}
		if !strings.Contains(waiting.Body.String(), `"stage":"shadow","backend":"b","detail":"unknown"`) {
			t.Error("missing shadow fallback", waiting.Body.String())
		}
		if pending := scrapeAdmissionMetrics(t, h)["gateway_shadow_choice_total"].GetMetric(); len(pending) != 0 {
			t.Error("shadow choice counted before grant", pending)
		}

		if got := queues["a"].State(); got != (queue.State{Active: 1, Waiting: 1}) {
			t.Error("expected first waiter on A", got)
		}

		overflow, fallback := subscribe()
		if got := send(overflow); got != `{"backend":"b"}` {
			t.Error("expected overflow on B", got)
		}
		synctest.Wait()
		if !strings.Contains(fallback.Body.String(), `"stage":"select","backend":"b","detail":"backlog"`) {
			t.Error("missing fallback reason", fallback.Body.String())
		}
		close(allow)
		for range 2 {
			if got := <-done; got != `{"backend":"a"}` {
				t.Error("expected A", got)
			}
		}

		checkPrefixMetrics(t, h, 2, 1)
		data := scrapeAdmissionMetrics(t, h)
		choices := data["gateway_shadow_choice_total"].GetMetric()
		if len(choices) != 1 || choices[0].GetCounter().GetValue() != 1 ||
			choices[0].Label[0].GetValue() != "a" || choices[0].Label[1].GetValue() != "unknown" {
			t.Fatal("expected one admitted comparison on A with missing history", choices)
		}

		unknown := data["gateway_wait_estimate_unavailable_total"].GetMetric()
		if len(unknown) != 2 || unknown[0].GetCounter().GetValue()+unknown[1].GetCounter().GetValue() != 1 {
			t.Fatal("first waiter should have no history", unknown)
		}
	})
}

func checkPrefixMetrics(t *testing.T, handler http.Handler, preferred, fallback float64) {
	t.Helper()

	samples := scrapeAdmissionMetrics(t, handler)["gateway_prefix_route_total"].GetMetric()
	if len(samples) != 2 {
		t.Fatalf("got %d prefix route series, want 2", len(samples))
	}

	for _, sample := range samples {
		want := map[string]float64{"preferred": preferred, "fallback": fallback}[sample.Label[0].GetValue()]
		if sample.GetCounter().GetValue() != want {
			t.Fatalf("unexpected prefix counter %v, want %v", sample, want)
		}
	}
}

// TestWaitEstimate checks a shadow prediction against a real queue grant using virtual time.
func TestWaitEstimate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := integrationQueue(t, queue.Options{Slots: 1, Capacity: 1, WaitTimeout: time.Second})
		m := metrics.New(metrics.Options{
			Backends: map[string]*queue.Queue{"primary": q}, MaxScrapes: 1, ScrapeTimeout: time.Second,
		})

		durations := []time.Duration{200 * time.Millisecond, 800 * time.Millisecond, 700 * time.Millisecond, 0}
		serve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			duration := durations[0]
			durations = durations[1:]
			time.Sleep(duration)
			_, _ = io.WriteString(w, `{"usage":{"prompt_tokens":3,"completion_tokens":2}}`)
		})

		h := m.Observe(NewHandler(HandlerOptions{
			Backends: []Backend{{
				Name: "primary", Admission: q, NonStreaming: serve,
				Quota: testTokenQuota(), Usage: testUsageRecorder(),
			}},
			Health:         testBackendHealth{},
			Metrics:        m,
			Authentication: testAuthenticator(),
			RequestLimits:  testRequestLimits(),
			Limits:         ChatLimits{MaxBodyBytes: 2048, MaxTokens: 8},
		}))
		send := func() {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, admissionRequest(t.Context(), false))
			if w.Code != http.StatusOK {
				t.Error(w.Code)
			}
		}

		send()
		send()
		go send()
		synctest.Wait()
		time.Sleep(300 * time.Millisecond)
		send()
		synctest.Wait()

		samples := scrapeAdmissionMetrics(t, h)["gateway_wait_estimate_seconds"].GetMetric()
		if len(samples) != 3 {
			t.Fatal("missing estimate histograms")
		}
		for _, sample := range samples {
			want := map[string]float64{"predicted": 0.5, "observed": 0.4, "absolute_error": 0.1}[sample.Label[1].GetValue()]
			if sample.GetHistogram().GetSampleCount() != 1 || sample.GetHistogram().GetSampleSum() != want {
				t.Fatalf("unexpected wait estimate %v, want %v", sample, want)
			}
		}
	})
}
