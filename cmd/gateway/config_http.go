package main

import (
	"fmt"
	"strconv"
	"time"

	"github.com/therealshek/llmgate/internal/store"
)

const (
	readHeaderTimeout      = 5 * time.Second
	readTimeout            = 10 * time.Second
	idleTimeout            = 60 * time.Second
	shutdownCleanupTimeout = 3 * time.Second
)

type serverConfig struct {
	address         string
	shutdownTimeout time.Duration
}

// chatConfig bounds one client request across its backend attempts.
type chatConfig struct {
	maxRequestBodyBytes int64
	maxOutputTokens     int64 // Ceiling and default when omitted.
	maxBackendAttempts  int
}

// loadServerConfig sets the public listener and graceful drain deadline.
func loadServerConfig(getenv func(string) string) (serverConfig, error) {
	address := getenv("GATEWAY_ADDR")
	if address == "" {
		address = ":8080"
	}

	timeout, err := envDuration(getenv, "GATEWAY_SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return serverConfig{}, err
	}

	return serverConfig{address: address, shutdownTimeout: timeout}, nil
}

// loadChatConfig bounds the request body, generated output and backend selections.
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
