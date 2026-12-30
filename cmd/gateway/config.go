package main

import (
	"fmt"
	"time"
)

// config contains validated startup settings. Dependencies are assembled in run.
type config struct {
	server             serverConfig
	traceToken         string
	chat               chatConfig
	inference          inferenceConfig
	postgres           postgresConfig
	redis              redisConfig
	quota              quotaConfig
	authCacheTTL       time.Duration
	usageWriteTimeout  time.Duration
	metricsKeyCapacity int
}

// loadConfig is the single environment-loading boundary. Each subsystem validates its settings.
func loadConfig(getenv func(string) string) (config, error) {
	var (
		cfg config
		err error
	)

	// Validate each subsystem before constructing any clients or listeners.
	cfg.postgres, err = loadPostgresConfig(getenv)
	if err != nil {
		return config{}, err
	}

	cfg.redis, err = loadRedisConfig(getenv)
	if err != nil {
		return config{}, err
	}

	cfg.server, err = loadServerConfig(getenv)
	if err != nil {
		return config{}, err
	}

	// Check identity caching and the daily token policy.
	cfg.authCacheTTL, err = envDuration(getenv, "GATEWAY_AUTH_CACHE_TTL", 30*time.Second)
	if err != nil {
		return config{}, err
	}

	cfg.quota, err = loadQuotaConfig(getenv)
	if err != nil {
		return config{}, err
	}

	cfg.traceToken = getenv("GATEWAY_TRACE_TOKEN")
	if cfg.traceToken != "" && len(cfg.traceToken) < 32 {
		return config{}, fmt.Errorf("GATEWAY_TRACE_TOKEN must contain at least 32 bytes")
	}

	// Bound telemetry before wiring the request handlers.
	cfg.metricsKeyCapacity, err = loadMetricsKeyCapacity(getenv)
	if err != nil {
		return config{}, err
	}

	cfg.usageWriteTimeout, err = envDuration(getenv, "GATEWAY_USAGE_WRITE_TIMEOUT", 2*time.Second)
	if err != nil {
		return config{}, err
	}

	// Validate client limits and the available inference targets.
	cfg.chat, err = loadChatConfig(getenv)
	if err != nil {
		return config{}, err
	}

	cfg.inference, err = loadInferenceConfig(getenv)
	if err != nil {
		return config{}, err
	}

	return cfg, nil
}

// envDuration uses the default only for an unset or empty setting.
func envDuration(
	getenv func(string) string,
	key string,
	fallback time.Duration,
) (time.Duration, error) {
	val := getenv(key)
	if val == "" {
		return fallback, nil
	}

	d, err := time.ParseDuration(val)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, &configError{cause: err})
	}

	if d <= 0 {
		return 0, fmt.Errorf("validate %s: must be positive, got %v", key, d)
	}

	return d, nil
}
