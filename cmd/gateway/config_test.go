package main

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestLoadConfigUpstreamURL checks optional backend URLs and rejects unsafe or invalid settings.
func TestLoadConfigUpstreamURL(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		wantError bool
	}{
		{name: "HTTP backend", value: "http://localhost:8081"},
		{name: "HTTPS base path", value: "https://backend.example/api/"},
		{name: "IPv6 backend", value: "http://[::1]:8081"},
		{name: "relative path", value: "/api", wantError: true},
		{name: "missing host", value: "http:///api", wantError: true},
		{name: "unsupported scheme", value: "ftp://backend.example", wantError: true},
		{name: "credentials", value: "http://user:secret@localhost:8081", wantError: true},
		{name: "malformed credentials", value: "http://user:secret%zz@localhost", wantError: true},
		{name: "query", value: "http://localhost?token=secret", wantError: true},
		{name: "empty query", value: "http://localhost?", wantError: true},
		{name: "fragment", value: "http://localhost#secret", wantError: true},
		{name: "empty fragment", value: "http://localhost#", wantError: true},
		{name: "invalid port", value: "http://localhost:invalid", wantError: true},
		{name: "zero port", value: "http://localhost:0", wantError: true},
		{name: "out of range port", value: "http://localhost:65536", wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := loadConfig(func(key string) string {
				if key == "GATEWAY_DATABASE_URL" {
					return "postgres://localhost/llmgate"
				}

				if key == "GATEWAY_UPSTREAM_URL" {
					return tt.value
				}

				return ""
			})
			if tt.wantError {
				if err == nil {
					t.Fatal("loadConfig() expected error, got nil")
				}

				if !strings.Contains(err.Error(), "GATEWAY_UPSTREAM_URL") ||
					strings.Contains(err.Error(), "secret") {
					t.Fatalf("error must identify the setting without exposing credentials: %v", err)
				}

				if !reflect.DeepEqual(cfg, config{}) {
					t.Fatalf("invalid URL returned partial config: %+v", cfg)
				}

				return
			}

			if err != nil {
				t.Fatalf("loadConfig() unexpected error: %v", err)
			}

			if len(cfg.inference.targets) != 1 || cfg.inference.targets[0].url.String() != tt.value {
				t.Fatalf("upstream URL = %v, want %q", cfg.inference.targets, tt.value)
			}
		})
	}
}

func TestLoadConfig(t *testing.T) {
	cfg, err := loadConfig(func(key string) string {
		if key == "GATEWAY_DATABASE_URL" {
			return "postgres://localhost/db"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}

	want := config{
		server:            serverConfig{address: ":8080", shutdownTimeout: 10 * time.Second},
		postgres:          postgresConfig{url: "postgres://localhost/db", maxConnections: 10},
		redis:             redisConfig{url: "redis://127.0.0.1:6379/0", commandTimeout: 500 * time.Millisecond},
		authCacheTTL:      30 * time.Second,
		usageWriteTimeout: 2 * time.Second,
		quota:             quotaConfig{promptCountTimeout: 2 * time.Second},
		chat: chatConfig{
			maxRequestBodyBytes: 1 << 20,
			maxOutputTokens:     1024,
			maxBackendAttempts:  2,
		},
		inference: inferenceConfig{
			circuitBreaker:        backendCircuitConfig{failureThreshold: 3, cooldown: 10 * time.Second},
			responseHeaderTimeout: 30 * time.Second,
			jsonResponseTimeout:   30 * time.Second,
			streamIdleTimeout:     30 * time.Second,
			health: backendHealthConfig{
				probeTimeout:     2 * time.Second,
				probeInterval:    5 * time.Second,
				failureThreshold: 3,
				successThreshold: 2,
			},
			admission: inferenceAdmissionConfig{
				defaultActiveSlots:   1,
				defaultQueueCapacity: 4,
				queueWaitTimeout:     5 * time.Second,
			},
		},
	}

	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("defaults = %+v, want %+v", cfg, want)
	}
}

// TestConfigOverrides uses distinct deadlines to catch settings wired to the wrong operation.
func TestConfigOverrides(t *testing.T) {
	env := map[string]string{
		"GATEWAY_ROUTING_POLICY":       "prefix_affinity",
		"GATEWAY_DATABASE_URL":         "postgres://localhost/db",
		"GATEWAY_DATABASE_MAX_CONNS":   "3",
		"GATEWAY_REDIS_URL":            "redis://localhost:6380/1",
		"GATEWAY_QUOTA_REDIS_TIMEOUT":  "250ms",
		"GATEWAY_AUTH_CACHE_TTL":       "45s",
		"GATEWAY_METRICS_KEY_CAPACITY": "10",
		"GATEWAY_USAGE_WRITE_TIMEOUT":  "750ms",

		"GATEWAY_ADDR":                    "127.0.0.1:9090",
		"GATEWAY_SHUTDOWN_TIMEOUT":        "15s",
		"GATEWAY_MAX_BODY_BYTES":          "2048",
		"GATEWAY_MAX_TOKENS":              "512",
		"GATEWAY_UPSTREAM_HEADER_TIMEOUT": "3s",
		"GATEWAY_STREAM_IDLE_TIMEOUT":     "4s",
		"GATEWAY_UPSTREAM_TIMEOUT":        "20s",
	}

	cfg, err := loadConfig(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}

	if !cfg.inference.prefixAffinity {
		t.Fatal("prefix affinity override lost")
	}

	if cfg.postgres.maxConnections != 3 || cfg.redis.url != env["GATEWAY_REDIS_URL"] ||
		cfg.redis.commandTimeout != 250*time.Millisecond || cfg.usageWriteTimeout != 750*time.Millisecond {
		t.Fatal("storage overrides lost")
	}

	if cfg.authCacheTTL != 45*time.Second || cfg.metricsKeyCapacity != 10 {
		t.Fatal("cache or metrics override lost")
	}

	if cfg.server.address != env["GATEWAY_ADDR"] || cfg.server.shutdownTimeout != 15*time.Second ||
		cfg.chat.maxRequestBodyBytes != 2048 || cfg.chat.maxOutputTokens != 512 {
		t.Fatal("HTTP overrides lost")
	}

	if cfg.inference.responseHeaderTimeout != 3*time.Second || cfg.inference.streamIdleTimeout != 4*time.Second ||
		cfg.inference.jsonResponseTimeout != 20*time.Second {
		t.Fatal("upstream deadlines changed")
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, tt := range []struct{ key, value string }{
		{"GATEWAY_ROUTING_POLICY", "private-value"},
		{"GATEWAY_DATABASE_URL", ""},
		{"GATEWAY_DATABASE_MAX_CONNS", "0"},
		{"GATEWAY_DATABASE_MAX_CONNS", "2147483648"},
		{"GATEWAY_QUOTA_REDIS_TIMEOUT", "-1s"},
		{"GATEWAY_QUOTA_REDIS_TIMEOUT", "private-value"},
		{"GATEWAY_USAGE_WRITE_TIMEOUT", "0s"},
		{"GATEWAY_USAGE_WRITE_TIMEOUT", "private-value"},
		{"GATEWAY_TRACE_TOKEN", "private-value"},
		{"GATEWAY_AUTH_CACHE_TTL", "0s"},
		{"GATEWAY_AUTH_CACHE_TTL", "private-value"},
		{"GATEWAY_METRICS_KEY_CAPACITY", "-1"},
		{"GATEWAY_METRICS_KEY_CAPACITY", "private-value"},
		{"GATEWAY_READINESS_TIMEOUT", "0s"},
		{"GATEWAY_UPSTREAM_HEADER_TIMEOUT", "private-value"},
		{"GATEWAY_STREAM_IDLE_TIMEOUT", "-1s"},
		{"GATEWAY_UPSTREAM_TIMEOUT", "0s"},
		{"GATEWAY_SHUTDOWN_TIMEOUT", "0s"},
		{"GATEWAY_MAX_BODY_BYTES", "private-value"},
		{"GATEWAY_MAX_BODY_BYTES", "0"},
		{"GATEWAY_MAX_BODY_BYTES", "-1"},
	} {
		t.Run(tt.key+"/"+tt.value, func(t *testing.T) {
			_, err := loadConfig(func(k string) string {
				if k == tt.key {
					return tt.value
				}
				if k == "GATEWAY_DATABASE_URL" {
					return "postgres://localhost/db"
				}
				return ""
			})
			if err == nil || !strings.Contains(err.Error(), tt.key) || strings.Contains(err.Error(), "private-value") {
				t.Fatal("missing or unsafe configuration error", err)
			}
		})
	}
}

func TestBackendHealthConfig(t *testing.T) {
	env := map[string]string{
		"GATEWAY_DATABASE_URL":             "postgres://localhost/llmgate",
		"GATEWAY_BACKEND_HEALTH_INTERVAL":  "250ms",
		"GATEWAY_BACKEND_HEALTH_FAILURES":  "4",
		"GATEWAY_BACKEND_HEALTH_SUCCESSES": "3",
	}

	cfg, err := loadConfig(func(key string) string { return env[key] })
	if err != nil {
		t.Fatal(err)
	}

	if cfg.inference.health.probeInterval != 250*time.Millisecond || cfg.inference.health.failureThreshold != 4 || cfg.inference.health.successThreshold != 3 {
		t.Fatalf("unexpected health configuration: %v, %d, %d", cfg.inference.health.probeInterval, cfg.inference.health.failureThreshold, cfg.inference.health.successThreshold)
	}

	for _, key := range []string{
		"GATEWAY_BACKEND_HEALTH_INTERVAL", "GATEWAY_BACKEND_HEALTH_FAILURES", "GATEWAY_BACKEND_HEALTH_SUCCESSES",
	} {
		for _, value := range []string{"0", "-1", "invalid", "99999999999999999999999999999"} {
			t.Run(key+"/"+value, func(t *testing.T) {
				_, err := loadConfig(func(name string) string {
					if name == "GATEWAY_DATABASE_URL" {
						return "postgres://localhost/llmgate"
					}

					if name == key {
						return value
					}

					return ""
				})
				if err == nil || !strings.Contains(err.Error(), key) {
					t.Fatalf("invalid health setting error = %v", err)
				}
			})
		}
	}
}

// TestInferenceQueueConfig checks custom and zero-waiting capacity, and rejects invalid limits.
func TestInferenceQueueConfig(t *testing.T) {
	for _, capacity := range []string{"0", "8"} {
		cfg, err := loadConfig(func(name string) string {
			switch name {
			case "GATEWAY_DATABASE_URL":
				return "postgres://localhost/llmgate"
			case "GATEWAY_BACKEND_SLOTS":
				return "3"
			case "GATEWAY_BACKEND_QUEUE_CAPACITY":
				return capacity
			case "GATEWAY_BACKEND_QUEUE_TIMEOUT":
				return "250ms"
			default:
				return ""
			}
		})
		if err != nil {
			t.Fatal(err)
		}

		if cfg.inference.admission.defaultActiveSlots != 3 || strconv.Itoa(cfg.inference.admission.defaultQueueCapacity) != capacity || cfg.inference.admission.queueWaitTimeout != 250*time.Millisecond {
			t.Fatal("queue overrides were not applied")
		}
	}

	for _, name := range []string{"GATEWAY_BACKEND_SLOTS", "GATEWAY_BACKEND_QUEUE_CAPACITY", "GATEWAY_BACKEND_QUEUE_TIMEOUT"} {
		values := []string{"-1", "invalid", "99999999999999999999999999999"}
		if name != "GATEWAY_BACKEND_QUEUE_CAPACITY" {
			values = append(values, "0")
		}

		for _, value := range values {
			t.Run(name+"/"+value, func(t *testing.T) {
				_, err := loadConfig(func(key string) string {
					if key == "GATEWAY_DATABASE_URL" {
						return "postgres://localhost/llmgate"
					}

					if key == name {
						return value
					}

					return ""
				})
				if err == nil || !strings.Contains(err.Error(), name) {
					t.Fatalf("invalid queue configuration error = %v", err)
				}
			})
		}
	}
}

// TestAttemptConfiguration checks failover defaults, opt-out, and the hard two-attempt bound.
func TestAttemptConfiguration(t *testing.T) {
	for _, value := range []string{"", "1", "2", "0", "3", "-1", "many"} {
		t.Run("value="+value, func(t *testing.T) {
			cfg, err := loadConfig(func(name string) string {
				if name == "GATEWAY_DATABASE_URL" {
					return "postgres://localhost/test"
				}

				if name == "GATEWAY_MAX_ATTEMPTS" {
					return value
				}

				return ""
			})

			valid := value == "" || value == "1" || value == "2"
			if (err == nil) != valid {
				t.Fatal(value, err)
			}

			if valid {
				want := 2
				if value == "1" {
					want = 1
				}

				if cfg.chat.maxBackendAttempts != want {
					t.Fatal(cfg.chat.maxBackendAttempts, want)
				}
			}
		})
	}
}
