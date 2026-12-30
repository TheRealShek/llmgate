package generate

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/therealshek/llmgate/internal/eval/schema"
)

const (
	// ProfileSweep generates constant-rate intervals over an explicit list of target RPS values.
	ProfileSweep = "sweep"
	// ProfileOverload generates the 50% / 90% / 150% / 50% capacity profile.
	ProfileOverload = "overload"

	// CallerDeveloper identifies short-turn developer traffic (75% of requests).
	CallerDeveloper = "developer"
	// CallerAssistant identifies longer-turn assistant traffic (25% of requests).
	CallerAssistant = "assistant"

	// DefaultModel is the model name placed in generated chat completion payloads.
	DefaultModel = "default"
	// DefaultSplit is the default dataset split label recorded on generated schedules.
	DefaultSplit = "dev"
	// DefaultStepDuration is the default duration of each interval step.
	DefaultStepDuration = 30 * time.Second
	// DefaultDevMaxTokens is the default max_tokens for developer requests.
	DefaultDevMaxTokens = 128
	// DefaultAssistantMaxTokens is the default max_tokens for assistant requests.
	DefaultAssistantMaxTokens = 256
	// DefaultTTFTDev is the default streaming TTFT deadline for developer requests.
	DefaultTTFTDev = 500 * time.Millisecond
	// DefaultE2EDev is the default end-to-end deadline for developer requests.
	DefaultE2EDev = 10 * time.Second
	// DefaultTTFTAssistant is the default streaming TTFT deadline for assistant requests.
	DefaultTTFTAssistant = 1000 * time.Millisecond
	// DefaultE2EAssistant is the default end-to-end deadline for assistant requests.
	DefaultE2EAssistant = 20 * time.Second
	// DefaultDrainTimeout is the default post-window drain timeout.
	DefaultDrainTimeout = 30 * time.Second

	// maxGeneratedRequests bounds in-memory schedule generation to prevent slice allocation panics.
	maxGeneratedRequests = 1_000_000
	// DefaultMaxStartDelay is the default maximum allowed dispatch lag.
	DefaultMaxStartDelay = 100 * time.Millisecond
)

type overloadStep struct {
	name       string
	multiplier float64
}

var overloadSteps = []overloadStep{
	{name: "base-50", multiplier: 0.50},
	{name: "ramp-90", multiplier: 0.90},
	{name: "peak-150", multiplier: 1.50},
	{name: "recovery-50", multiplier: 0.50},
}

// Config specifies parameters for deterministic schedule generation.
type Config struct {
	Profile            string
	Seed               int64
	ExperimentID       string
	Split              string
	Model              string
	Rates              []float64
	CapacityRPS        float64
	StepDuration       time.Duration
	DevMaxTokens       int
	AssistantMaxTokens int
	TTFTDev            time.Duration
	E2EDev             time.Duration
	TTFTAssistant      time.Duration
	E2EAssistant       time.Duration
	DrainTimeout       *time.Duration
	MaxStartDelay      *time.Duration
	WarmupCount        int
}

// ParseRates parses a comma-separated list of positive finite RPS values.
func ParseRates(raw string) ([]float64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: rates must not be empty", ErrInvalidConfig)
	}

	parts := strings.Split(trimmed, ",")
	rates := make([]float64, 0, len(parts))
	for _, part := range parts {
		token := strings.TrimSpace(part)
		if token == "" {
			return nil, fmt.Errorf("%w: empty entry in rates %q", ErrInvalidConfig, raw)
		}
		rate, err := strconv.ParseFloat(token, 64)
		if err != nil || math.IsNaN(rate) || math.IsInf(rate, 0) || rate <= 0 {
			return nil, fmt.Errorf("%w: invalid rate %q", ErrInvalidConfig, token)
		}
		rates = append(rates, rate)
	}

	return rates, nil
}

// NormalizeAndValidate fills default values and validates all generator parameters.
func (c *Config) NormalizeAndValidate() error {
	// Apply defaults for omitted optional settings.
	if c.Split == "" {
		c.Split = DefaultSplit
	}
	if c.Model == "" {
		c.Model = DefaultModel
	}
	if c.StepDuration == 0 {
		c.StepDuration = DefaultStepDuration
	}
	if c.DevMaxTokens == 0 {
		c.DevMaxTokens = DefaultDevMaxTokens
	}
	if c.AssistantMaxTokens == 0 {
		c.AssistantMaxTokens = DefaultAssistantMaxTokens
	}
	if c.TTFTDev == 0 {
		c.TTFTDev = DefaultTTFTDev
	}
	if c.E2EDev == 0 {
		c.E2EDev = DefaultE2EDev
	}
	if c.TTFTAssistant == 0 {
		c.TTFTAssistant = DefaultTTFTAssistant
	}
	if c.E2EAssistant == 0 {
		c.E2EAssistant = DefaultE2EAssistant
	}
	if c.DrainTimeout == nil {
		d := DefaultDrainTimeout
		c.DrainTimeout = &d
	}
	if c.MaxStartDelay == nil {
		d := DefaultMaxStartDelay
		c.MaxStartDelay = &d
	}
	if c.ExperimentID == "" {
		c.ExperimentID = fmt.Sprintf("%s-seed-%d", c.Profile, c.Seed)
	}

	// Validate profile and load rate settings.
	switch c.Profile {
	case ProfileSweep:
		if len(c.Rates) == 0 {
			return fmt.Errorf("%w: sweep profile requires at least one rate", ErrInvalidConfig)
		}
		for i, r := range c.Rates {
			if math.IsNaN(r) || math.IsInf(r, 0) || r <= 0 {
				return fmt.Errorf("%w: rates[%d] must be positive and finite", ErrInvalidConfig, i)
			}
		}
	case ProfileOverload:
		if math.IsNaN(c.CapacityRPS) || math.IsInf(c.CapacityRPS, 0) || c.CapacityRPS <= 0 {
			return fmt.Errorf("%w: overload profile requires positive finite capacity_rps", ErrInvalidConfig)
		}
	default:
		return fmt.Errorf("%w: unsupported profile %q (expected %s or %s)", ErrInvalidConfig, c.Profile, ProfileSweep, ProfileOverload)
	}

	// Validate timing, token limits, and SLO bounds.
	if c.StepDuration < time.Millisecond {
		return fmt.Errorf("%w: step_duration must be at least 1ms", ErrInvalidConfig)
	}
	if c.DevMaxTokens <= 0 || c.AssistantMaxTokens <= 0 {
		return fmt.Errorf("%w: max_tokens must be positive", ErrInvalidConfig)
	}
	if c.TTFTDev < time.Millisecond || c.E2EDev < time.Millisecond {
		return fmt.Errorf("%w: developer deadlines must be at least 1ms", ErrInvalidConfig)
	}
	if c.TTFTAssistant < time.Millisecond || c.E2EAssistant < time.Millisecond {
		return fmt.Errorf("%w: assistant deadlines must be at least 1ms", ErrInvalidConfig)
	}
	if c.TTFTDev > c.E2EDev {
		return fmt.Errorf("%w: ttft_dev must not exceed e2e_dev", ErrInvalidConfig)
	}
	if c.TTFTAssistant > c.E2EAssistant {
		return fmt.Errorf("%w: ttft_assistant must not exceed e2e_assistant", ErrInvalidConfig)
	}
	if *c.DrainTimeout < 0 {
		return fmt.Errorf("%w: drain_timeout must be non-negative", ErrInvalidConfig)
	}
	if *c.MaxStartDelay < 0 {
		return fmt.Errorf("%w: max_start_delay must be non-negative", ErrInvalidConfig)
	}
	if c.WarmupCount < 0 {
		return fmt.Errorf("%w: warmup_count must be non-negative", ErrInvalidConfig)
	}
	if strings.TrimSpace(c.Model) == "" {
		return fmt.Errorf("%w: model must not be empty", ErrInvalidConfig)
	}
	if strings.TrimSpace(c.Split) == "" {
		return fmt.Errorf("%w: split must not be empty", ErrInvalidConfig)
	}
	if strings.TrimSpace(c.ExperimentID) == "" {
		return fmt.Errorf("%w: experiment_id must not be empty", ErrInvalidConfig)
	}

	return nil
}

// Generate deterministically builds a validated Schedule for the configured profile and seed.
func Generate(cfg Config) (schema.Schedule, error) {
	if err := cfg.NormalizeAndValidate(); err != nil {
		return schema.Schedule{}, err
	}

	// Build the seeded PRNG and interval layout.
	rng := rand.New(rand.NewPCG(uint64(cfg.Seed), uint64(cfg.Seed)^0x9e3779b97f4a7c15))
	stepMS := cfg.StepDuration.Milliseconds()
	stepSec := float64(stepMS) / 1000.0
	intervals := buildIntervals(cfg, stepMS)
	measuredWindowMS := int64(len(intervals)) * stepMS

	// Build optional warm-up requests before the measured window.
	if cfg.WarmupCount > maxGeneratedRequests {
		return schema.Schedule{}, fmt.Errorf("%w: warmup_count %d exceeds limit %d", ErrInvalidConfig, cfg.WarmupCount, maxGeneratedRequests)
	}
	warmup := make([]schema.WarmupRequest, 0, cfg.WarmupCount)
	for i := range cfg.WarmupCount {
		caller := CallerDeveloper
		maxTokens := cfg.DevMaxTokens
		if i%4 == 3 {
			caller = CallerAssistant
			maxTokens = cfg.AssistantMaxTokens
		}
		payload, err := marshalPayload(cfg.Model, maxTokens, fmt.Sprintf("warmup seed=%d idx=%d caller=%s", cfg.Seed, i, caller))
		if err != nil {
			return schema.Schedule{}, err
		}
		warmup = append(warmup, schema.WarmupRequest{
			ID:       fmt.Sprintf("warmup-%03d", i+1),
			Caller:   caller,
			Workload: caller,
			Payload:  payload,
		})
	}

	// Determine per-interval request counts and generate an exact shuffled 75/25 caller mix.
	counts := make([]int, len(intervals))
	totalRequests := 0
	for i, iv := range intervals {
		rawCount := math.Round(iv.TargetRPS * stepSec)
		if math.IsNaN(rawCount) || math.IsInf(rawCount, 0) || rawCount < 1 {
			return schema.Schedule{}, fmt.Errorf("%w: interval %q rate %g over %s rounds to %v requests (must be at least 1)", ErrInvalidConfig, iv.ID, iv.TargetRPS, cfg.StepDuration, rawCount)
		}
		if rawCount > float64(maxGeneratedRequests) {
			return schema.Schedule{}, fmt.Errorf("%w: interval %q request count %g exceeds limit %d", ErrInvalidConfig, iv.ID, rawCount, maxGeneratedRequests)
		}
		count := int(rawCount)
		if totalRequests > maxGeneratedRequests-count {
			return schema.Schedule{}, fmt.Errorf("%w: total request count exceeds limit %d", ErrInvalidConfig, maxGeneratedRequests)
		}
		counts[i] = count
		totalRequests += count
	}

	callers := buildCallerMix(totalRequests, rng)

	// Populate evenly spaced requests per interval with deterministic payloads.
	requests := make([]schema.ScheduledRequest, 0, totalRequests)
	reqIdx := 0
	for ivIdx, iv := range intervals {
		count := counts[ivIdx]
		spacingMS := float64(stepMS) / float64(count)
		for j := range count {
			caller := callers[reqIdx]
			maxTokens := cfg.DevMaxTokens
			if caller == CallerAssistant {
				maxTokens = cfg.AssistantMaxTokens
			}

			arrivalMS := iv.StartMS + int64(float64(j)*spacingMS)
			if arrivalMS >= iv.EndMS {
				arrivalMS = iv.EndMS - 1
			}

			id := fmt.Sprintf("req-%06d", reqIdx+1)
			prompt := fmt.Sprintf("eval seed=%d id=%s interval=%s caller=%s nonce=%d", cfg.Seed, id, iv.ID, caller, rng.Uint64())
			payload, err := marshalPayload(cfg.Model, maxTokens, prompt)
			if err != nil {
				return schema.Schedule{}, err
			}

			requests = append(requests, schema.ScheduledRequest{
				ID:         id,
				Caller:     caller,
				IntervalID: iv.ID,
				ArrivalMS:  arrivalMS,
				Workload:   caller,
				Payload:    payload,
				Stream:     true,
			})
			reqIdx++
		}
	}

	schedule := schema.Schedule{
		SchemaVersion:      schema.ScheduleSchemaVersion,
		ScoringRuleVersion: schema.ScoringRuleVersion,
		ExperimentID:       cfg.ExperimentID,
		Split:              cfg.Split,
		Seed:               cfg.Seed,
		MeasuredWindowMS:   measuredWindowMS,
		DrainTimeoutMS:     cfg.DrainTimeout.Milliseconds(),
		MaxStartDelayMS:    cfg.MaxStartDelay.Milliseconds(),
		Intervals:          intervals,
		Callers: map[string]schema.CallerSLO{
			CallerDeveloper: {
				TTFTDeadlineMS: cfg.TTFTDev.Milliseconds(),
				E2EDeadlineMS:  cfg.E2EDev.Milliseconds(),
			},
			CallerAssistant: {
				TTFTDeadlineMS: cfg.TTFTAssistant.Milliseconds(),
				E2EDeadlineMS:  cfg.E2EAssistant.Milliseconds(),
			},
		},
		Warmup:   warmup,
		Requests: requests,
	}

	if err := schedule.Validate(); err != nil {
		return schema.Schedule{}, err
	}

	return schedule, nil
}

// buildIntervals turns explicit rates or capacity multipliers into consecutive time windows.
func buildIntervals(cfg Config, stepMS int64) []schema.Interval {
	if cfg.Profile == ProfileSweep {
		intervals := make([]schema.Interval, 0, len(cfg.Rates))
		for i, rate := range cfg.Rates {
			startMS := int64(i) * stepMS
			intervals = append(intervals, schema.Interval{
				ID:        fmt.Sprintf("step-%02d", i+1),
				StartMS:   startMS,
				EndMS:     startMS + stepMS,
				TargetRPS: rate,
			})
		}
		return intervals
	}

	intervals := make([]schema.Interval, 0, len(overloadSteps))
	for i, step := range overloadSteps {
		startMS := int64(i) * stepMS
		intervals = append(intervals, schema.Interval{
			ID:        step.name,
			StartMS:   startMS,
			EndMS:     startMS + stepMS,
			TargetRPS: cfg.CapacityRPS * step.multiplier,
		})
	}
	return intervals
}

// buildCallerMix creates an exact 75/25 developer/assistant slice and shuffles it deterministically.
func buildCallerMix(total int, rng *rand.Rand) []string {
	devCount := int(math.Round(float64(total) * 0.75))
	callers := make([]string, total)
	for i := range devCount {
		callers[i] = CallerDeveloper
	}
	for i := devCount; i < total; i++ {
		callers[i] = CallerAssistant
	}
	rng.Shuffle(len(callers), func(i, j int) {
		callers[i], callers[j] = callers[j], callers[i]
	})
	return callers
}

type chatPayload struct {
	Model     string        `json:"model"`
	Stream    bool          `json:"stream"`
	MaxTokens int           `json:"max_tokens"`
	Messages  []chatMessage `json:"messages"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// marshalPayload builds the chat body embedded in a scheduled request.
func marshalPayload(model string, maxTokens int, prompt string) (json.RawMessage, error) {
	raw, err := json.Marshal(chatPayload{
		Model:     model,
		Stream:    true,
		MaxTokens: maxTokens,
		Messages: []chatMessage{
			{Role: "user", Content: prompt},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("marshal request payload: %w", err)
	}
	return raw, nil
}
