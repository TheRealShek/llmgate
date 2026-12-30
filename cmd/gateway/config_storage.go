package main

import (
	"fmt"
	"strconv"
	"time"
)

// postgresConfig bounds this gateway's Postgres client pool.
type postgresConfig struct {
	url            string
	maxConnections int32
	connectTimeout time.Duration
}

// redisConfig bounds this gateway's Redis client pool.
type redisConfig struct {
	url            string
	maxConnections int
	connectTimeout time.Duration
}

// usageConfig bounds per-attempt best-effort usage logging.
type usageConfig struct {
	writeTimeout        time.Duration
	observationMaxBytes int // Metadata observation buffer, not an output limit.
}

func loadPostgresConfig(getenv func(string) string) (postgresConfig, error) {
	cfg := postgresConfig{
		url:            getenv("GATEWAY_DATABASE_URL"),
		maxConnections: 10,
		connectTimeout: 5 * time.Second,
	}

	var err error

	if cfg.url == "" {
		return postgresConfig{}, fmt.Errorf("validate GATEWAY_DATABASE_URL: required")
	}

	if val := getenv("GATEWAY_DATABASE_MAX_CONNS"); val != "" {
		n, err := strconv.ParseInt(val, 10, 32)
		if err != nil || n <= 0 {
			return postgresConfig{}, fmt.Errorf("validate GATEWAY_DATABASE_MAX_CONNS: requires a positive integer")
		}

		cfg.maxConnections = int32(n)
	}

	cfg.connectTimeout, err = envDuration(getenv, "GATEWAY_DATABASE_CONNECT_TIMEOUT", cfg.connectTimeout)
	if err != nil {
		return postgresConfig{}, err
	}

	return cfg, nil
}

func loadRedisConfig(getenv func(string) string) (redisConfig, error) {
	cfg := redisConfig{
		url:            "redis://127.0.0.1:6379/0",
		maxConnections: 10,
		connectTimeout: 2 * time.Second,
	}

	var err error

	if val := getenv("GATEWAY_REDIS_URL"); val != "" {
		cfg.url = val
	}

	if val := getenv("GATEWAY_REDIS_MAX_CONNS"); val != "" {
		limit, err := strconv.Atoi(val)
		if err != nil || limit <= 0 {
			return redisConfig{}, fmt.Errorf("validate GATEWAY_REDIS_MAX_CONNS: requires a positive integer")
		}

		cfg.maxConnections = limit
	}

	cfg.connectTimeout, err = envDuration(getenv, "GATEWAY_REDIS_CONNECT_TIMEOUT", cfg.connectTimeout)
	if err != nil {
		return redisConfig{}, err
	}

	return cfg, nil
}

// loadUsageConfig bounds best-effort usage observation and writes.
func loadUsageConfig(getenv func(string) string) (usageConfig, error) {
	cfg := usageConfig{
		writeTimeout:        2 * time.Second,
		observationMaxBytes: 64 << 10,
	}

	var err error

	cfg.writeTimeout, err = envDuration(getenv, "GATEWAY_USAGE_WRITE_TIMEOUT", cfg.writeTimeout)
	if err != nil {
		return usageConfig{}, err
	}

	if value := getenv("GATEWAY_USAGE_MAX_BYTES"); value != "" {
		cfg.observationMaxBytes, err = strconv.Atoi(value)
		if err != nil || cfg.observationMaxBytes <= 0 {
			return usageConfig{}, fmt.Errorf("validate GATEWAY_USAGE_MAX_BYTES: requires a positive integer")
		}
	}

	return cfg, nil
}
