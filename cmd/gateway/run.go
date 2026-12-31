package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"

	"github.com/therealshek/llmgate/internal/auth"
	"github.com/therealshek/llmgate/internal/backend"
	"github.com/therealshek/llmgate/internal/gateway"
	"github.com/therealshek/llmgate/internal/metrics"
	"github.com/therealshek/llmgate/internal/proxy"
	"github.com/therealshek/llmgate/internal/queue"
	"github.com/therealshek/llmgate/internal/quota"
	"github.com/therealshek/llmgate/internal/ratelimit"
	"github.com/therealshek/llmgate/internal/requestlog"
	"github.com/therealshek/llmgate/internal/router"
	"github.com/therealshek/llmgate/internal/store"
	"github.com/therealshek/llmgate/internal/trace"
	"github.com/therealshek/llmgate/internal/usage"
)

// run owns the command or server lifetime, including shutdown of shared dependencies.
func run(ctx context.Context) error {
	// Run key creation without starting listeners or background workers.
	if len(os.Args) > 1 {
		if os.Args[1] != "key-create" {
			return fmt.Errorf("unsupported command: use key-create or start without arguments")
		}

		return createKey(ctx, os.Args[2:], os.Stdout, os.Getenv)
	}

	// Validate all settings before opening connections.
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		return fmt.Errorf("load gateway config: %w", err)
	}

	// Use Postgres for key lookups and best-effort usage writes.
	pool, err := store.OpenPool(ctx, cfg.postgres.url, store.PoolLimits{
		MaxConns:       cfg.postgres.maxConnections,
		ConnectTimeout: postgresConnectTimeout,
	})
	if err != nil {
		return fmt.Errorf("initialize gateway database: %w", err)
	}
	defer pool.Close()

	keys := store.NewKeyStore(pool)
	authentication := auth.NewAuthenticator(keys, auth.Options{
		LookupTimeout: keyStoreTimeout,
		CacheTTL:      cfg.authCacheTTL,
		CacheCapacity: authCacheCapacity,
	})

	// Keep both pools open through shutdown so admitted
	// requests finish without losing shared dependencies during shutdown.
	redisClient, err := ratelimit.OpenClient(ctx, cfg.redis.url, ratelimit.ClientLimits{
		MaxConns:       redisMaxConnections,
		ConnectTimeout: redisConnectTimeout,
		CommandTimeout: cfg.redis.commandTimeout,
	})
	if err != nil {
		return fmt.Errorf("initialize request limiting: %w", err)
	}
	defer redisClient.Close()

	buckets := ratelimit.NewRedisStore(redisClient)
	requestLimits := ratelimit.NewLimiter(buckets, cfg.redis.commandTimeout)

	usageStore := store.NewUsageStore(pool)

	transport := newBackendTransport(cfg.inference)
	defer transport.CloseIdleConnections()

	// Health checks, routing and metrics refer to the same named backends.
	targets := make([]backend.Target, 0, len(cfg.inference.targets))
	backends := make([]gateway.Backend, 0, len(cfg.inference.targets))
	admissions := make(map[string]*queue.Queue, len(cfg.inference.targets))

	for _, target := range cfg.inference.targets {
		reservations := quota.NewRedisStore(redisClient)
		inferenceBackend, err := buildBackend(
			target, cfg, transport, reservations, usageStore,
		)
		if err != nil {
			return err
		}

		targets = append(targets, backend.Target{Name: target.name, URL: target.url})
		admissions[target.name] = inferenceBackend.Admission
		backends = append(backends, inferenceBackend)
	}

	registry, err := backend.NewRegistry(targets, transport, backend.HealthOptions{
		Interval:  cfg.inference.health.probeInterval,
		Timeout:   cfg.inference.health.probeTimeout,
		Failures:  cfg.inference.health.failureThreshold,
		Successes: cfg.inference.health.successThreshold,
	})
	if err != nil {
		return fmt.Errorf("initialize backend registry: %w", err)
	}

	// Health monitoring survives HTTP drain, then stops before transport cleanup.
	stopHealth := startWorker(registry.Run)
	defer stopHealth()

	// Public requests pass through logging and metrics before routing.
	gatewayMetrics := metrics.New(metrics.Options{
		KeyCapacity:   cfg.metricsKeyCapacity,
		MaxScrapes:    maxConcurrentScrapes,
		ScrapeTimeout: metricsScrapeTimeout,
		Backends:      admissions,
		Health:        registry,
	})

	routes := gateway.NewHandler(gateway.HandlerOptions{
		PrefixAffinity: cfg.inference.prefixAffinity,
		CircuitBreaker: router.CircuitOptions{
			FailureThreshold: cfg.inference.circuitBreaker.failureThreshold,
			Cooldown:         cfg.inference.circuitBreaker.cooldown,
		},
		Backends:       backends,
		Health:         registry,
		Readiness:      backend.NewReadinessHandler(registry),
		Authentication: authentication,
		RequestLimits:  requestLimits,
		Metrics:        gatewayMetrics,
		Limits: gateway.ChatLimits{
			MaxBodyBytes:       cfg.chat.maxRequestBodyBytes,
			MaxTokens:          cfg.chat.maxOutputTokens,
			MaxAttempts:        cfg.chat.maxBackendAttempts,
			StreamErrorTimeout: cfg.inference.streamIdleTimeout,
		},
	})

	observedRoutes := gatewayMetrics.Observe(routes)
	loggedRoutes := requestlog.NewHandler(trace.Wrap(observedRoutes, cfg.traceToken), slog.Default())

	// Bound request reads and idle connections without limiting response streams.
	server := &http.Server{
		Addr:              cfg.server.address,
		Handler:           loggedRoutes,
		ReadTimeout:       readTimeout,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
	}

	servers := []namedServer{{name: "gateway", server: server}}

	// Bind the listener before handing its lifetime to the shutdown loop.
	bound, err := listenServers(servers)
	if err != nil {
		return err
	}

	return runServers(ctx, bound, cfg.server.shutdownTimeout, shutdownCleanupTimeout)
}

// startWorker returns a stop function that waits for the worker to exit.
// Shutdown signals start HTTP draining, so only the caller stops the worker.
func startWorker(run func(context.Context)) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		run(ctx)
	}()

	return func() {
		cancel()
		<-done
	}
}

// newBackendTransport clones the default transport so gateway deadlines stay local.
func newBackendTransport(cfg inferenceConfig) *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: upstreamConnectTimeout}).DialContext
	transport.TLSHandshakeTimeout = upstreamConnectTimeout
	transport.ResponseHeaderTimeout = cfg.responseHeaderTimeout

	return transport
}

// buildBackend ties admission, counting, usage logging and both proxies to one target.
func buildBackend(
	target backendConfig,
	cfg config,
	transport http.RoundTripper,
	reservations *quota.RedisStore,
	usageStore *store.UsageStore,
) (gateway.Backend, error) {
	// Each backend owns its own queue and slot limit.
	admission, err := queue.New(queue.Options{
		Slots:       target.slots,
		Capacity:    target.queueCapacity,
		WaitTimeout: cfg.inference.admission.queueWaitTimeout,
	})
	if err != nil {
		return gateway.Backend{}, fmt.Errorf("initialize backend %s admission: %w", target.name, err)
	}

	// Count on the selected backend and reserve against the shared Redis budget.
	counter := quota.NewCounter(target.url, transport, maxCountResponseBytes)
	tokenQuota := quota.NewLimiter(counter, reservations, quota.Options{
		CountTimeout: cfg.quota.promptCountTimeout,
		RedisTimeout: cfg.redis.commandTimeout,
		GracePercent: cfg.quota.gracePercent,
	})

	// Tag each attempt with the same backend that receives the prompt.
	recorder := usage.NewRecorder(usage.Options{
		Store:        usageStore,
		Backend:      target.name,
		WriteTimeout: cfg.usageWriteTimeout,
		MaxBytes:     usageObservationBytes,
	})

	return gateway.Backend{
		Name:         target.name,
		Admission:    admission,
		Quota:        tokenQuota,
		Usage:        recorder,
		NonStreaming: proxy.NewNonStreamingHandler(target.url, transport, cfg.inference.jsonResponseTimeout),
		Streaming:    proxy.NewStreamingHandler(target.url, transport, cfg.inference.streamIdleTimeout),
	}, nil
}
