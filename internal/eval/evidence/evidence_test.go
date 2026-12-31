package evidence

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParsePrometheusMetrics(t *testing.T) {
	body := strings.Join([]string{
		`# HELP gateway_active_streams Active streams`,
		`# TYPE gateway_active_streams gauge`,
		`gateway_active_streams{backend="gpu"} 3`,
		`gateway_queue_depth{backend="gpu"} 2`,
		`gateway_queue_depth{backend="private"} 3`,
		`gateway_backend_healthy{backend="gpu"} 0`,
		`gateway_backend_healthy{backend="cpu"} 1`,
		`gateway_requests_total{key_id="secret-key-1",backend="b0",status="200"} 12`,
		`gateway_requests_total{key_id="secret-key-2",backend="b1",status="200"} 8`,
		`gateway_requests_total{key_id="secret-key-1",backend="b0",status="429"} 2`,
		`gateway_rejected_total{reason="queue_full"} 4`,
		`gateway_rejected_total{reason="rate_limited"} 1`,
		`unrelated_metric{foo="bar"} 99`,
	}, "\n")

	snap, err := parsePrometheusMetrics([]byte(body), "gpu", "cpu")
	if err != nil {
		t.Fatalf("parsePrometheusMetrics failed: %v", err)
	}
	gpu, cpu := snap.Backends["gpu"], snap.Backends["cpu"]
	if len(snap.Backends) != 2 || gpu.Healthy == nil || *gpu.Healthy != 0 ||
		cpu.Healthy == nil || *cpu.Healthy != 1 || cpu.QueueDepth != nil ||
		gpu.ActiveStreams == nil || *gpu.ActiveStreams != 3 || gpu.QueueDepth == nil || *gpu.QueueDepth != 2 {
		t.Fatalf("unexpected per-backend gauges: %+v", snap.Backends)
	}

	if snap.ActiveStreams == nil || *snap.ActiveStreams != 3 {
		t.Fatalf("active_streams = %v, want 3", snap.ActiveStreams)
	}
	if snap.QueueDepth == nil || *snap.QueueDepth != 5 {
		t.Fatalf("queue_depth = %v, want 5", snap.QueueDepth)
	}
	if snap.RequestsTotal == nil || *snap.RequestsTotal != 22 {
		t.Fatalf("requests_total = %v, want 22", snap.RequestsTotal)
	}
	if snap.RequestsByStatus["200"] != 20 || snap.RequestsByStatus["429"] != 2 {
		t.Fatalf("requests_by_status = %v, want {200:20, 429:2}", snap.RequestsByStatus)
	}
	if snap.RejectedTotal == nil || *snap.RejectedTotal != 5 {
		t.Fatalf("rejected_total = %v, want 5", snap.RejectedTotal)
	}

	raw, _ := json.Marshal(snap)
	if strings.Contains(string(raw), "secret-key") {
		t.Fatalf("snapshot leaked key_id label: %s", raw)
	}
}

func TestParsePrometheusMetricsEdgeCases(t *testing.T) {
	t.Run("rejects plain text", func(t *testing.T) {
		if _, err := parsePrometheusMetrics([]byte("hello world\n")); err == nil {
			t.Fatal("expected parse error for plain text")
		}
	})

	t.Run("rejects unsupported metrics only", func(t *testing.T) {
		if _, err := parsePrometheusMetrics([]byte(`unrelated_metric{foo="bar"} 99` + "\n")); err == nil {
			t.Fatal("expected parse error when no supported gateway metrics are present")
		}
	})

	t.Run("matches exact status label key", func(t *testing.T) {
		body := `gateway_requests_total{upstream_status="503",status="200"} 4` + "\n"
		snap, err := parsePrometheusMetrics([]byte(body))
		if err != nil {
			t.Fatalf("parsePrometheusMetrics failed: %v", err)
		}
		if snap.RequestsByStatus["200"] != 4 {
			t.Fatalf("requests_by_status[200] = %v, want 4", snap.RequestsByStatus["200"])
		}
		if _, exists := snap.RequestsByStatus["503"]; exists {
			t.Fatalf("unexpected upstream_status leaked into requests_by_status: %v", snap.RequestsByStatus)
		}
	})

	t.Run("rejects aggregate float overflow", func(t *testing.T) {
		body := strings.Join([]string{
			`gateway_requests_total{status="200"} 1e308`,
			`gateway_requests_total{status="200"} 1e308`,
		}, "\n")
		if _, err := parsePrometheusMetrics([]byte(body)); err == nil {
			t.Fatal("expected parse error on float overflow")
		}
	})
}

func TestParseSlots(t *testing.T) {
	body := `[
		{"id": 0, "is_processing": true},
		{"id": 1, "is_processing": false},
		{"id": 2, "state": 1},
		{"id": 3, "state": 0}
	]`

	snap, err := parseSlots([]byte(body))
	if err != nil {
		t.Fatalf("parseSlots failed: %v", err)
	}
	if snap.Total != 4 || snap.Busy != 2 || snap.Idle != 2 {
		t.Fatalf("slots = %+v, want {Total:4 Busy:2 Idle:2}", snap)
	}

	if _, err := parseSlots([]byte(`null`)); err == nil {
		t.Fatalf("expected error for null slots JSON")
	}
	if _, err := parseSlots([]byte(`[null,{}]`)); err == nil {
		t.Fatalf("expected error for null or empty slot entries")
	}
}

func TestSamplerEndToEndAndErrors(t *testing.T) {
	metricsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("gateway_active_streams 2\ngateway_queue_depth 1\n"))
	}))
	defer metricsSrv.Close()

	slotsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"is_processing":true},{"is_processing":false}]`))
	}))
	defer slotsSrv.Close()

	httpErrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer httpErrSrv.Close()

	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(500 * time.Millisecond):
			_, _ = w.Write([]byte(`[]`))
		case <-r.Context().Done():
		}
	}))
	defer slowSrv.Close()

	oversizedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("a", 1024)))
	}))
	defer oversizedSrv.Close()

	outPath := filepath.Join(t.TempDir(), "evidence.jsonl")
	t0 := time.Now().Add(-5 * time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sampler, err := Start(ctx, t0, Config{
		RunID:            "run-1",
		MetricsURL:       metricsSrv.URL + "/v1/metrics?token=should-not-appear",
		SlotsURLs:        []string{slotsSrv.URL + "/slots", httpErrSrv.URL + "/slots", slowSrv.URL + "/slots", oversizedSrv.URL + "/slots"},
		Interval:         50 * time.Millisecond,
		PollTimeout:      80 * time.Millisecond,
		MaxResponseBytes: 256,
		OutputPath:       outPath,
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	time.Sleep(180 * time.Millisecond)
	if err := sampler.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	samples := readSamples(t, outPath)
	if len(samples) < 5 {
		t.Fatalf("expected at least 5 samples, got %d", len(samples))
	}

	sawMetricsOK := false
	sawSlotsOK := false
	sawHTTPErr := false
	sawTimeout := false
	sawParseErr := false
	var prevOffset int64 = -1

	for _, s := range samples {
		if strings.Contains(s.Source, "should-not-appear") {
			t.Fatalf("source leaked query string: %s", s.Source)
		}
		if s.OffsetNS < prevOffset {
			t.Fatalf("offsets not monotonic: %d < %d", s.OffsetNS, prevOffset)
		}
		prevOffset = s.OffsetNS

		switch {
		case s.Kind == KindMetrics && s.Status == StatusOK && s.Metrics != nil:
			sawMetricsOK = true
		case s.Kind == KindSlots && s.Status == StatusOK && s.Slots != nil && s.Slots.Total == 2 && s.Slots.Busy == 1:
			sawSlotsOK = true
		case s.Status == StatusHTTPError && s.HTTPStatus != nil && *s.HTTPStatus == http.StatusServiceUnavailable:
			sawHTTPErr = true
		case s.Status == StatusTimeout:
			sawTimeout = true
		case s.Status == StatusParseError:
			sawParseErr = true
		}
	}

	if !sawMetricsOK || !sawSlotsOK || !sawHTTPErr || !sawTimeout || !sawParseErr {
		t.Fatalf("missing expected statuses: metricsOK=%v slotsOK=%v httpErr=%v timeout=%v parseErr=%v",
			sawMetricsOK, sawSlotsOK, sawHTTPErr, sawTimeout, sawParseErr)
	}
}

func readSamples(t *testing.T, path string) []Sample {
	t.Helper()

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()

	var out []Sample
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var s Sample
		if err := json.Unmarshal(scanner.Bytes(), &s); err != nil {
			t.Fatalf("unmarshal sample: %v", err)
		}
		out = append(out, s)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan %s: %v", path, err)
	}
	return out
}
