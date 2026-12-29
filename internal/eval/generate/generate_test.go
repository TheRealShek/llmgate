package generate

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/therealshek/llmgate/internal/eval/schema"
)

func TestGenerateSweepDeterministicAndMix(t *testing.T) {
	cfg := Config{
		Profile:      ProfileSweep,
		Seed:         42,
		ExperimentID: "sweep-exp",
		Split:        "dev",
		Model:        "qwen-test",
		Rates:        []float64{2, 4, 2},
		StepDuration: 10 * time.Second,
		WarmupCount:  4,
	}

	schedA, err := Generate(cfg)
	if err != nil {
		t.Fatalf("Generate A failed: %v", err)
	}
	schedB, err := Generate(cfg)
	if err != nil {
		t.Fatalf("Generate B failed: %v", err)
	}

	rawA, err := json.Marshal(schedA)
	if err != nil {
		t.Fatalf("marshal A failed: %v", err)
	}
	rawB, err := json.Marshal(schedB)
	if err != nil {
		t.Fatalf("marshal B failed: %v", err)
	}
	if !bytes.Equal(rawA, rawB) {
		t.Fatalf("expected byte-identical output for identical seed")
	}

	// Verify round-trip parsing and schema v2 rules.
	parsed, err := schema.ParseSchedule(rawA)
	if err != nil {
		t.Fatalf("ParseSchedule failed: %v", err)
	}
	if parsed.ScoringRuleVersion != schema.ScoringRuleVersion {
		t.Fatalf("scoring_rule_version = %d, want %d", parsed.ScoringRuleVersion, schema.ScoringRuleVersion)
	}
	if len(parsed.Intervals) != 3 {
		t.Fatalf("interval count = %d, want 3", len(parsed.Intervals))
	}
	if parsed.MeasuredWindowMS != 30_000 {
		t.Fatalf("measured_window_ms = %d, want 30000", parsed.MeasuredWindowMS)
	}
	if len(parsed.Warmup) != 4 {
		t.Fatalf("warmup count = %d, want 4", len(parsed.Warmup))
	}

	// 20 + 40 + 20 = 80 requests -> exactly 60 developer / 20 assistant.
	if len(parsed.Requests) != 80 {
		t.Fatalf("request count = %d, want 80", len(parsed.Requests))
	}
	devCount := 0
	assistantCount := 0
	for _, req := range parsed.Requests {
		if !req.Stream {
			t.Fatalf("request %s must be streaming", req.ID)
		}
		switch req.Caller {
		case CallerDeveloper:
			devCount++
		case CallerAssistant:
			assistantCount++
		default:
			t.Fatalf("unexpected caller %q", req.Caller)
		}
	}
	if devCount != 60 || assistantCount != 20 {
		t.Fatalf("mix = %d/%d, want 60/20", devCount, assistantCount)
	}
}

func TestGenerateOverloadIntervalLayout(t *testing.T) {
	cfg := Config{
		Profile:      ProfileOverload,
		Seed:         7,
		CapacityRPS:  10,
		StepDuration: 2 * time.Second,
	}

	sched, err := Generate(cfg)
	if err != nil {
		t.Fatalf("Generate overload failed: %v", err)
	}

	wantRates := []float64{5, 9, 15, 5}
	if len(sched.Intervals) != len(wantRates) {
		t.Fatalf("interval count = %d, want %d", len(sched.Intervals), len(wantRates))
	}
	for i, want := range wantRates {
		iv := sched.Intervals[i]
		if math.Abs(iv.TargetRPS-want) > 1e-9 {
			t.Fatalf("interval[%d].TargetRPS = %v, want %v", i, iv.TargetRPS, want)
		}
		wantStart := int64(i) * 2000
		if iv.StartMS != wantStart || iv.EndMS != wantStart+2000 {
			t.Fatalf("interval[%d] range = [%d, %d), want [%d, %d)", i, iv.StartMS, iv.EndMS, wantStart, wantStart+2000)
		}
	}

	// Verify seed changes request ordering/payloads.
	otherCfg := cfg
	otherCfg.Seed = 8
	other, err := Generate(otherCfg)
	if err != nil {
		t.Fatalf("Generate other seed failed: %v", err)
	}
	rawA, _ := json.Marshal(sched.Requests)
	rawB, _ := json.Marshal(other.Requests)
	if bytes.Equal(rawA, rawB) {
		t.Fatalf("expected different seeds to produce different requests")
	}
}

func TestGenerateValidationErrors(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
	}{
		{name: "unknown profile", cfg: Config{Profile: "burst"}},
		{name: "sweep missing rates", cfg: Config{Profile: ProfileSweep}},
		{name: "overload zero capacity", cfg: Config{Profile: ProfileOverload, CapacityRPS: 0}},
		{name: "ttft exceeds e2e", cfg: Config{Profile: ProfileOverload, CapacityRPS: 1, TTFTDev: 5 * time.Second, E2EDev: 2 * time.Second}},
		{name: "unrepresentable low rate", cfg: Config{Profile: ProfileSweep, Rates: []float64{0.1}, StepDuration: time.Second}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Generate(tc.cfg)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestGeneratePreservesExplicitZeroTimeouts(t *testing.T) {
	zero := time.Duration(0)
	sched, err := Generate(Config{
		Profile:       ProfileSweep,
		Seed:          1,
		Rates:         []float64{1},
		StepDuration:  time.Second,
		DrainTimeout:  &zero,
		MaxStartDelay: &zero,
	})
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	if sched.DrainTimeoutMS != 0 {
		t.Fatalf("drain_timeout_ms = %d, want 0", sched.DrainTimeoutMS)
	}
	if sched.MaxStartDelayMS != 0 {
		t.Fatalf("max_start_delay_ms = %d, want 0", sched.MaxStartDelayMS)
	}
}

func TestParseRates(t *testing.T) {
	rates, err := ParseRates(" 1, 2.5 , 4 ")
	if err != nil {
		t.Fatalf("ParseRates failed: %v", err)
	}
	if len(rates) != 3 || rates[0] != 1 || rates[1] != 2.5 || rates[2] != 4 {
		t.Fatalf("rates = %v, want [1 2.5 4]", rates)
	}
	for _, bad := range []string{"", "1,,2", "0", "-1", "NaN", "Inf", "abc"} {
		if _, err := ParseRates(bad); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("ParseRates(%q) err = %v, want ErrInvalidConfig", bad, err)
		}
	}
}

func TestGenerateRejectsExcessiveRequestCount(t *testing.T) {
	_, err := Generate(Config{
		Profile:      ProfileSweep,
		Seed:         1,
		Rates:        []float64{1e18},
		StepDuration: time.Second,
	})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for excessive request count, got %v", err)
	}

	_, err = Generate(Config{
		Profile:      ProfileSweep,
		Seed:         1,
		Rates:        []float64{1},
		StepDuration: time.Second,
		WarmupCount:  maxGeneratedRequests + 1,
	})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for excessive warmup count, got %v", err)
	}
}
