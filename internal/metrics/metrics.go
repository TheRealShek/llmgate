// Package metrics owns process-local Prometheus instrumentation for the public gateway.
package metrics

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/therealshek/llmgate/internal/queue"
	"github.com/therealshek/llmgate/internal/requestlog"
	"github.com/therealshek/llmgate/internal/router"
)

// Options bounds authenticated key labels and simultaneous scrape work.
type Options struct {
	KeyCapacity   int
	MaxScrapes    int
	ScrapeTimeout time.Duration
	Backends      map[string]*queue.Queue // Fixed names and optional local queue-depth sources.
	Health        router.Health           // Cached probe state for the configured backends.
}

// Metrics owns one private registry. Startup shares it with the public handler.
type Metrics struct {
	registry      *prometheus.Registry
	requests      *prometheus.CounterVec
	duration      *prometheus.HistogramVec
	ttft          *prometheus.HistogramVec
	active        *prometheus.GaugeVec
	queueWait     *prometheus.HistogramVec
	rejected      *prometheus.CounterVec
	prefixRoute   *prometheus.CounterVec
	reuseForecast *prometheus.CounterVec
	tokens        *prometheus.CounterVec
	engineTokens  *prometheus.CounterVec
	engineSeconds *prometheus.CounterVec
	engineSamples *prometheus.CounterVec
	waitEstimate  *prometheus.HistogramVec
	waitUnknown   *prometheus.CounterVec
	prefillTime   *prometheus.HistogramVec
	shadowChoice  *prometheus.CounterVec
	scrape        http.Handler
	scrapeTimeout time.Duration
	mu            sync.Mutex
	keys          map[int64]string
	keyCapacity   int
	backends      map[string]bool
}

// New creates request and admission metrics without global registration or background work.
// Startup validates all limits before construction.
func New(options Options) *Metrics {
	// Use a private registry so gateway instances do not share collectors.
	m := &Metrics{
		registry:      prometheus.NewRegistry(),
		keys:          make(map[int64]string),
		backends:      make(map[string]bool),
		keyCapacity:   options.KeyCapacity,
		scrapeTimeout: options.ScrapeTimeout,
	}
	m.requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_requests_total",
		Help: "Finished public requests by bounded key ID, selected backend, and HTTP status.",
	}, []string{"key", "backend", "status"})
	m.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_request_duration_seconds",
		Help:    "Public request time through handler finalization, including accounting.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300},
	}, []string{"backend"})
	m.ttft = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_ttft_seconds",
		Help:    "Arrival to first complete nonterminal SSE data event accepted by the response writer.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120},
	}, []string{"backend"})
	m.active = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_active_streams",
		Help: "Admitted streaming inference attempts currently proxying, including prefill.",
	}, []string{"backend"})
	m.registry.MustRegister(m.requests, m.duration, m.ttft, m.active)
	waitBuckets := []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}
	m.queueWait = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_queue_wait_seconds",
		Help:    "Time spent acquiring inference capacity, including immediate, rejected, and canceled attempts.",
		Buckets: waitBuckets,
	}, []string{"backend"})
	m.rejected = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_rejected_total",
		Help: "Request rejections by rate limit, routing, or queue failure reason.",
	}, []string{"reason"})
	m.rejected.WithLabelValues("rate_limit")
	m.rejected.WithLabelValues("queue_full")
	m.rejected.WithLabelValues("queue_timeout")
	m.rejected.WithLabelValues("no_backend")
	m.prefixRoute = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_prefix_route_total",
		Help: "Backend selections under prefix affinity, including retries.",
	}, []string{"result"})
	m.prefixRoute.WithLabelValues("preferred")
	m.prefixRoute.WithLabelValues("fallback")
	m.reuseForecast = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_prefix_prediction_total",
		Help: "Completed single-slot prefix forecasts by reported prompt reuse (high means at least half cached).",
	}, []string{"backend", "prediction", "reuse"})
	m.registry.MustRegister(m.queueWait, m.rejected, m.prefixRoute, m.reuseForecast)

	// Keep full reported usage separate from work the engine actually performed.
	m.tokens = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_tokens_total",
		Help: "API usage tokens reported by completed attempts with valid usage.",
	}, []string{"backend", "kind"})
	m.engineTokens = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_engine_tokens_total",
		Help: "Evaluated, cached and generated tokens from complete engine timing samples.",
	}, []string{"backend", "kind"})
	m.engineSeconds = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_engine_seconds_total",
		Help: "Sum of per-request engine phase durations in seconds, including overlapping work.",
	}, []string{"backend", "phase"})
	m.engineSamples = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_engine_samples_total",
		Help: "Completed attempts with or without a usable engine timing sample.",
	}, []string{"backend", "result"})
	m.registry.MustRegister(m.tokens, m.engineTokens, m.engineSeconds, m.engineSamples)

	m.waitEstimate = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_wait_estimate_seconds",
		Help:    "Predicted, observed and absolute error seconds for first waiters granted a slot with a prediction.",
		Buckets: waitBuckets,
	}, []string{"backend", "kind"})
	m.waitUnknown = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_wait_estimate_unavailable_total",
		Help: "First waiters granted a slot without comparable history.",
	}, []string{"backend"})
	m.prefillTime = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_prefill_estimate_seconds",
		Help:    "Predicted, observed and absolute error seconds for completed prefill forecasts.",
		Buckets: waitBuckets,
	}, []string{"backend", "kind"})
	m.shadowChoice = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_shadow_choice_total",
		Help: "Admitted first waiters compared with an idle alternative, by actual backend and shadow decision.",
	}, []string{"backend", "decision"})
	m.registry.MustRegister(m.waitEstimate, m.waitUnknown, m.prefillTime, m.shadowChoice)

	// Register health and queue observations only for configured backend names.
	for name, admission := range options.Backends {
		m.backends[name] = true
		m.duration.WithLabelValues(name)
		m.ttft.WithLabelValues(name)
		m.active.WithLabelValues(name)
		m.queueWait.WithLabelValues(name)
		m.waitUnknown.WithLabelValues(name)
		for _, kind := range []string{"predicted", "observed", "absolute_error"} {
			m.waitEstimate.WithLabelValues(name, kind)
		}
		m.tokens.WithLabelValues(name, "prompt")
		m.tokens.WithLabelValues(name, "completion")
		m.engineTokens.WithLabelValues(name, "evaluated")
		m.engineTokens.WithLabelValues(name, "cached")
		m.engineTokens.WithLabelValues(name, "generated")
		m.engineSeconds.WithLabelValues(name, "prefill")
		m.engineSeconds.WithLabelValues(name, "decode")
		m.engineSamples.WithLabelValues(name, "observed")
		m.engineSamples.WithLabelValues(name, "unavailable")

		if health := options.Health; health != nil {
			m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "gateway_backend_healthy",
				Help:        "Backend health after probe thresholds (1 healthy, 0 otherwise).",
				ConstLabels: prometheus.Labels{"backend": name},
			}, func() float64 {
				if healthy, _ := health.Availability(name); healthy {
					return 1
				}

				return 0
			}))
		}

		if admission != nil {
			m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "gateway_queue_depth",
				Help:        "Requests waiting for local inference capacity, excluding occupied slots.",
				ConstLabels: prometheus.Labels{"backend": name},
			}, func() float64 { return float64(admission.State().Waiting) }))
		}
	}

	// Expose initial series before the first request arrives.
	m.requests.WithLabelValues("none", "none", "200")
	m.duration.WithLabelValues("none")
	m.scrape = promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		MaxRequestsInFlight: options.MaxScrapes,
		Timeout:             options.ScrapeTimeout,
		DisableCompression:  true,
	})

	return m
}

// ServeHTTP exports only the private registry; it never queries Redis, Postgres, or the backend.
func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Only scrapes gain a write deadline. Streaming inference keeps its existing lifetime.
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Now().Add(m.scrapeTimeout)); err == nil {
		defer func() { _ = controller.SetWriteDeadline(time.Time{}) }()
	}

	m.scrape.ServeHTTP(w, r)
}

type contextKey struct{}

type request struct {
	metrics *Metrics
	started time.Time
	keyID   int64
	backend string
}

// Observe surrounds routing after request logging has established arrival time.
// Scrapes are excluded so scraping cannot change its own request metrics.
func (m *Metrics) Observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodGet || r.Method == http.MethodHead) && r.URL.Path == "/v1/metrics" {
			next.ServeHTTP(w, r)
			return
		}

		started := requestlog.Started(r.Context())
		if started.IsZero() {
			started = time.Now()
		}

		original := r
		state := &request{metrics: m, started: started}
		r = r.WithContext(context.WithValue(r.Context(), contextKey{}, state))
		writer := &responseWriter{ResponseWriter: w}
		returned := false

		defer func() {
			// Routing updates the instrumented clone. Publish its matched pattern before
			// the outer request logger finishes, including during panic unwinding.
			original.Pattern = r.Pattern

			backend := "none"
			if state.backend != "" {
				backend = state.backend
			}

			status := writer.status.Load()
			if status == 0 && returned && r.Context().Err() == nil {
				status = http.StatusOK
			}

			label := "none"
			if status != 0 {
				label = strconv.Itoa(int(status))
			}

			m.requests.WithLabelValues(m.keyLabel(state.keyID), backend, label).Inc()
			m.duration.WithLabelValues(backend).Observe(time.Since(started).Seconds())
		}()

		next.ServeHTTP(writer, r)

		returned = true
	})
}

// Authenticate records the successful identity on the request's existing instrumentation state.
// The request goroutine owns this state; cancellation callbacks do not mutate it.
func Authenticate(ctx context.Context, id int64) {
	if state, ok := ctx.Value(contextKey{}).(*request); ok {
		state.keyID = id
	}
}

// EngineSample contains one validated engine report, independent of API usage.
type EngineSample struct {
	Evaluated int64
	Cached    int64
	Generated int64
	PrefillMS float64
	DecodeMS  float64
}

// CompletedInference records each completed attempt once, after the final SSE event or JSON body.
func CompletedInference(ctx context.Context, backend string, prompt, completion *int64, sample *EngineSample, prediction string) {
	state, ok := ctx.Value(contextKey{}).(*request)
	if !ok || !state.metrics.backends[backend] {
		return
	}

	m := state.metrics
	if prompt != nil && completion != nil {
		m.tokens.WithLabelValues(backend, "prompt").Add(float64(*prompt))
		m.tokens.WithLabelValues(backend, "completion").Add(float64(*completion))
	}

	if prediction != "" {
		reuse := "unavailable"
		switch {
		case sample == nil || (sample.Cached == 0 && sample.Evaluated == 0):
		case sample.Cached >= sample.Evaluated:
			reuse = "high"
		default:
			reuse = "low"
		}
		m.reuseForecast.WithLabelValues(backend, prediction, reuse).Inc()
	}

	if sample == nil {
		m.engineSamples.WithLabelValues(backend, "unavailable").Inc()
		return
	}

	m.engineSamples.WithLabelValues(backend, "observed").Inc()
	m.engineTokens.WithLabelValues(backend, "evaluated").Add(float64(sample.Evaluated))
	m.engineTokens.WithLabelValues(backend, "cached").Add(float64(sample.Cached))
	m.engineTokens.WithLabelValues(backend, "generated").Add(float64(sample.Generated))
	m.engineSeconds.WithLabelValues(backend, "prefill").Add(sample.PrefillMS / 1000)
	m.engineSeconds.WithLabelValues(backend, "decode").Add(sample.DecodeMS / 1000)
}

// PrefixRoute records a backend choice, not an engine cache hit.
func PrefixRoute(ctx context.Context, preferred bool) {
	if state, ok := ctx.Value(contextKey{}).(*request); ok {
		result := "fallback"
		if preferred {
			result = "preferred"
		}

		state.metrics.prefixRoute.WithLabelValues(result).Inc()
	}
}

// FirstWait compares the pre-admission estimate with the time to a successful grant.
func FirstWait(ctx context.Context, backend string, predicted, actual time.Duration) {
	state, ok := ctx.Value(contextKey{}).(*request)
	if !ok || !state.metrics.backends[backend] {
		return
	}

	if predicted == 0 {
		state.metrics.waitUnknown.WithLabelValues(backend).Inc()
		return
	}

	observeEstimate(state.metrics.waitEstimate, backend, predicted, actual)
}

// ShadowChoice counts hypothetical decisions separately from real assignments.
func ShadowChoice(ctx context.Context, backend, decision string) {
	if state, ok := ctx.Value(contextKey{}).(*request); ok && state.metrics.backends[backend] {
		state.metrics.shadowChoice.WithLabelValues(backend, decision).Inc()
	}
}

// PrefillEstimate compares a pre-selection forecast with engine time on the selected server.
func PrefillEstimate(ctx context.Context, backend string, predicted, actual time.Duration) {
	if state, ok := ctx.Value(contextKey{}).(*request); ok && state.metrics.backends[backend] {
		observeEstimate(state.metrics.prefillTime, backend, predicted, actual)
	}
}

func observeEstimate(estimates *prometheus.HistogramVec, backend string, predicted, actual time.Duration) {
	estimates.WithLabelValues(backend, "predicted").Observe(predicted.Seconds())
	estimates.WithLabelValues(backend, "observed").Observe(actual.Seconds())
	estimates.WithLabelValues(backend, "absolute_error").Observe((predicted - actual).Abs().Seconds())
}

// Admission records one completed capacity acquisition before quota preparation.
// Cancellations contribute wait time but are not overload rejections.
func Admission(ctx context.Context, backend string, elapsed time.Duration, err error) {
	state, ok := ctx.Value(contextKey{}).(*request)
	if !ok {
		return
	}

	if state.metrics.backends[backend] {
		state.metrics.queueWait.WithLabelValues(backend).Observe(elapsed.Seconds())
	}

	switch {
	case errors.Is(err, router.ErrNoBackend):
		state.metrics.rejected.WithLabelValues("no_backend").Inc()
	case errors.Is(err, queue.ErrFull):
		state.metrics.rejected.WithLabelValues("queue_full").Inc()
	case errors.Is(err, queue.ErrTimeout):
		state.metrics.rejected.WithLabelValues("queue_timeout").Inc()
	}
}

// SelectBackend attributes subsequent proxy measurements to a configured backend.
// Fixed startup names prevent request-controlled metric cardinality.
func SelectBackend(ctx context.Context, name string) {
	if state, ok := ctx.Value(contextKey{}).(*request); ok && state.metrics.backends[name] {
		state.backend = name
	}
}

// RateLimited counts requests denied by the authenticated key's request limit.
func RateLimited(ctx context.Context) {
	if state, ok := ctx.Value(contextKey{}).(*request); ok {
		state.metrics.rejected.WithLabelValues("rate_limit").Inc()
	}
}

// NoBackend counts a routing rejection that never selects an inference server.
func NoBackend(ctx context.Context) {
	if state, ok := ctx.Value(contextKey{}).(*request); ok {
		state.metrics.rejected.WithLabelValues("no_backend").Inc()
	}
}

// BeginInference returns proxy-lifetime cleanup for the already selected backend.
// Cleanup runs before quota settlement and usage writes, including panic unwinding.
func BeginInference(ctx context.Context, streaming bool) func() {
	state, ok := ctx.Value(contextKey{}).(*request)
	if !ok || state.backend == "" {
		return func() {}
	}

	if !streaming {
		return func() {}
	}

	active := state.metrics.active.WithLabelValues(state.backend)
	active.Inc()

	return active.Dec
}

// FirstData records TTFT once, when the existing SSE observer accepts its first data event.
func FirstData(ctx context.Context, at time.Time) {
	if state, ok := ctx.Value(contextKey{}).(*request); ok && state.backend != "" {
		state.metrics.ttft.WithLabelValues(state.backend).Observe(at.Sub(state.started).Seconds())
	}
}

// keyLabel bounds the number of distinct key IDs exported to Prometheus.
func (m *Metrics) keyLabel(id int64) string {
	if id <= 0 {
		return "none"
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if label, ok := m.keys[id]; ok {
		return label
	}

	if len(m.keys) >= m.keyCapacity {
		return "other"
	}

	label := strconv.FormatInt(id, 10)
	m.keys[id] = label

	return label
}

// responseWriter preserves response control while recording the first final HTTP status.
// ReverseProxy may flush on another goroutine, so status updates use atomic operations.
type responseWriter struct {
	http.ResponseWriter
	status atomic.Int32
}

// Unwrap exposes the underlying writer to response controllers.
func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// WriteHeader records the first final status while forwarding all headers.
func (w *responseWriter) WriteHeader(status int) {
	if status >= 200 || status == http.StatusSwitchingProtocols {
		w.status.CompareAndSwap(0, int32(status))
	}

	w.ResponseWriter.WriteHeader(status)
}

// Write accounts for an implicit success when the body arrives first.
func (w *responseWriter) Write(data []byte) (int, error) {
	w.status.CompareAndSwap(0, http.StatusOK)
	return w.ResponseWriter.Write(data)
}

// FlushError records implicit success only after the underlying flush succeeds.
func (w *responseWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err == nil {
		w.status.CompareAndSwap(0, http.StatusOK)
	}

	return err
}

// Flush preserves http.Flusher support for streaming handlers.
func (w *responseWriter) Flush() { _ = w.FlushError() }
