package main

import (
	"fmt"
	"strconv"
	"time"
)

const (
	postgresConnectTimeout = 5 * time.Second
	redisConnectTimeout    = 2 * time.Second
	redisMaxConnections    = 10
	usageObservationBytes  = 64 << 10
)

type postgresConfig struct {
	url            string
	maxConnections int32
}

type redisConfig struct {
	url            string
	commandTimeout time.Duration
}

// loadPostgresConfig validates the settings shared by the gateway and key-create.
func loadPostgresConfig(getenv func(string) string) (postgresConfig, error) {
	cfg := postgresConfig{
		url:            getenv("GATEWAY_DATABASE_URL"),
		maxConnections: 10,
	}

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

	return cfg, nil
}

// loadRedisConfig applies one command deadline to request credits and token quotas.
func loadRedisConfig(getenv func(string) string) (redisConfig, error) {
	url := getenv("GATEWAY_REDIS_URL")
	if url == "" {
		url = "redis://127.0.0.1:6379/0"
	}

	timeout, err := envDuration(getenv, "GATEWAY_QUOTA_REDIS_TIMEOUT", 500*time.Millisecond)
	if err != nil {
		return redisConfig{}, err
	}

	return redisConfig{url: url, commandTimeout: timeout}, nil
}
