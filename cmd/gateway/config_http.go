package main

import (
	"fmt"
	"strconv"
	"time"

	"github.com/therealshek/llmgate/internal/store"
)

// serverConfig owns the public address, shared HTTP limits, and shutdown budgets.
type serverConfig struct {
	address                string
	readHeaderTimeout      time.Duration
	readTimeout            time.Duration // Request-body reading, not response generation.
	idleTimeout            time.Duration // Between client keep-alive requests.
	shutdownTimeout        time.Duration
	shutdownCleanupTimeout time.Duration // Accounting after forced cancellation.
}

// chatConfig bounds one client request across its backend attempts.
type chatConfig struct {
	maxRequestBodyBytes int64
	maxOutputTokens     int64 // Ceiling and default when omitted.
	maxBackendAttempts  int
}

// loadServerConfig separates connection deadlines from shutdown budgets.
func loadServerConfig(getenv func(string) string) (serverConfig, error) {
	cfg := serverConfig{
		address:                ":8080",
		readHeaderTimeout:      5 * time.Second,
		readTimeout:            10 * time.Second,
		idleTimeout:            60 * time.Second,
		shutdownTimeout:        10 * time.Second,
		shutdownCleanupTimeout: 3 * time.Second,
	}

	var err error

	if val := getenv("GATEWAY_ADDR"); val != "" {
		cfg.address = val
	}

	// Bound client reads without setting a total streaming response deadline.
	cfg.readTimeout, err = envDuration(getenv, "GATEWAY_READ_TIMEOUT", cfg.readTimeout)
	if err != nil {
		return serverConfig{}, err
	}

	cfg.readHeaderTimeout, err = envDuration(
		getenv,
		"GATEWAY_READ_HEADER_TIMEOUT",
		cfg.readHeaderTimeout,
	)
	if err != nil {
		return serverConfig{}, err
	}

	cfg.idleTimeout, err = envDuration(getenv, "GATEWAY_IDLE_TIMEOUT", cfg.idleTimeout)
	if err != nil {
		return serverConfig{}, err
	}

	// Give forced cleanup a separate budget after graceful shutdown.
	cfg.shutdownTimeout, err = envDuration(getenv, "GATEWAY_SHUTDOWN_TIMEOUT", cfg.shutdownTimeout)
	if err != nil {
		return serverConfig{}, err
	}

	cfg.shutdownCleanupTimeout, err = envDuration(getenv, "GATEWAY_SHUTDOWN_CLEANUP_TIMEOUT", cfg.shutdownCleanupTimeout)
	if err != nil {
		return serverConfig{}, err
	}

	return cfg, nil
}

func loadChatConfig(getenv func(string) string) (chatConfig, error) {
	cfg := chatConfig{
		maxRequestBodyBytes: 1 << 20,
		maxOutputTokens:     1024,
		maxBackendAttempts:  2,
	}

	var err error

	if value := getenv("GATEWAY_MAX_ATTEMPTS"); value != "" {
		cfg.maxBackendAttempts, err = strconv.Atoi(value)
		if err != nil || cfg.maxBackendAttempts < 1 || cfg.maxBackendAttempts > 2 {
			return chatConfig{}, fmt.Errorf("validate GATEWAY_MAX_ATTEMPTS: requires 1 or 2")
		}
	}

	if val := getenv("GATEWAY_MAX_TOKENS"); val != "" {
		cfg.maxOutputTokens, err = strconv.ParseInt(val, 10, 64)
		if err != nil || cfg.maxOutputTokens <= 0 || cfg.maxOutputTokens > store.MaxExactLimit {
			return chatConfig{}, fmt.Errorf("validate GATEWAY_MAX_TOKENS: requires 1 to %d", store.MaxExactLimit)
		}
	}

	if val := getenv("GATEWAY_MAX_BODY_BYTES"); val != "" {
		cfg.maxRequestBodyBytes, err = strconv.ParseInt(val, 10, 64)
		if err != nil || cfg.maxRequestBodyBytes <= 0 {
			return chatConfig{}, fmt.Errorf("validate GATEWAY_MAX_BODY_BYTES: requires a positive integer")
		}
	}

	return cfg, nil
}
