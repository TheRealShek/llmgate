package schema

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	// ScheduleSchemaVersion is the supported version for materialized schedules.
	ScheduleSchemaVersion = 1
	// ProjectionSchemaVersion is the supported version for body-free scoring projections.
	ProjectionSchemaVersion = 1
	// ResultSchemaVersion is the supported version for run manifests and JSONL rows.
	ResultSchemaVersion = 2
	// ScoringRuleVersion identifies the exact classification and aggregation rules.
	ScoringRuleVersion = 2

	// ConnectionPolicyNewConnection disables HTTP keep-alive reuse between requests.
	ConnectionPolicyNewConnection = "new_connection"
	// ConnectionPolicyKeepAlive enables HTTP keep-alive pooling across requests.
	ConnectionPolicyKeepAlive = "keep_alive"

	// ClientStatusOK indicates HTTP 200 with a complete, valid protocol response.
	ClientStatusOK = "ok"
	// ClientStatusHTTPError indicates a non-200 HTTP response status.
	ClientStatusHTTPError = "http_error"
	// ClientStatusProtocolError indicates an HTTP 200 response with invalid or incomplete framing/content.
	ClientStatusProtocolError = "protocol_error"
	// ClientStatusTransportError indicates a network or dial error before receiving a complete response.
	ClientStatusTransportError = "transport_error"
	// ClientStatusTimeout indicates the per-request or drain deadline expired before completion.
	ClientStatusTimeout = "timeout"
	// ClientStatusCanceled indicates the caller canceled the run before completion.
	ClientStatusCanceled = "canceled"
	// ClientStatusMissedStart indicates the request was never dispatched within generator bounds.
	ClientStatusMissedStart = "missed_start"

	// MissedStartWorkerExhausted means no pre-started worker was idle at the arrival time.
	MissedStartWorkerExhausted = "worker_exhausted"
	// MissedStartSchedulerLate means the scheduler woke past max_start_delay_ms before picking a worker.
	MissedStartSchedulerLate = "scheduler_late"
	// MissedStartRunCanceled means the run context was canceled before dispatch.
	MissedStartRunCanceled = "run_canceled"

	// MSToNS converts integer millisecond offsets and deadlines to nanoseconds.
	MSToNS            = int64(1_000_000)
	maxSafeDurationMS = math.MaxInt64 / MSToNS

	// maxJSONLRowBytes bounds one JSONL result line loaded by the offline scorer.
	maxJSONLRowBytes = 1 << 20
)

// Schedule defines a frozen, replayable open-loop evaluation workload.
type Schedule struct {
	SchemaVersion      int                  `json:"schedule_schema_version"`
	ScoringRuleVersion int                  `json:"scoring_rule_version"`
	ExperimentID       string               `json:"experiment_id"`
	Split              string               `json:"split"`
	Seed               int64                `json:"seed,omitempty"`
	MeasuredWindowMS   int64                `json:"measured_window_ms"`
	DrainTimeoutMS     int64                `json:"drain_timeout_ms"`
	MaxStartDelayMS    int64                `json:"max_start_delay_ms"`
	Intervals          []Interval           `json:"intervals"`
	Callers            map[string]CallerSLO `json:"callers"`
	Warmup             []WarmupRequest      `json:"warmup,omitempty"`
	Requests           []ScheduledRequest   `json:"requests"`
}

// Interval names a half-open [start_ms, end_ms) load window on the single run timeline.
type Interval struct {
	ID        string  `json:"id"`
	StartMS   int64   `json:"start_ms"`
	EndMS     int64   `json:"end_ms"`
	TargetRPS float64 `json:"target_rps,omitempty"`
}

// CallerSLO defines per-caller deadlines and optional minimum on-time targets.
type CallerSLO struct {
	TTFTDeadlineMS int64   `json:"ttft_deadline_ms,omitempty"`
	E2EDeadlineMS  int64   `json:"e2e_deadline_ms"`
	MinOnTimeRate  float64 `json:"min_on_time_rate,omitempty"`
}

// WarmupRequest executes before t0 to prepare engine state without entering measured scores.
type WarmupRequest struct {
	ID           string          `json:"id"`
	Caller       string          `json:"caller"`
	Workload     string          `json:"workload,omitempty"`
	PrefixID     string          `json:"prefix_id,omitempty"`
	PassageGroup string          `json:"passage_group,omitempty"`
	Payload      json.RawMessage `json:"payload"`
}

// ScheduledRequest defines one timed request on the run timeline.
type ScheduledRequest struct {
	ID             string          `json:"id"`
	Caller         string          `json:"caller"`
	IntervalID     string          `json:"interval_id"`
	ArrivalMS      int64           `json:"arrival_ms"`
	Workload       string          `json:"workload,omitempty"`
	PrefixID       string          `json:"prefix_id,omitempty"`
	PassageGroup   string          `json:"passage_group,omitempty"`
	TTFTDeadlineMS *int64          `json:"ttft_deadline_ms,omitempty"`
	E2EDeadlineMS  *int64          `json:"e2e_deadline_ms,omitempty"`
	Payload        json.RawMessage `json:"payload"`

	// Stream is derived from Payload during ParseSchedule so schedule and body cannot disagree.
	Stream bool `json:"-"`
}

// Projection is a body-free copy of a schedule suitable for sharing and offline re-scoring.
type Projection struct {
	SchemaVersion      int                  `json:"projection_schema_version"`
	ScoringRuleVersion int                  `json:"scoring_rule_version"`
	ScheduleSHA256     string               `json:"schedule_sha256"`
	ExperimentID       string               `json:"experiment_id"`
	Split              string               `json:"split"`
	Seed               int64                `json:"seed,omitempty"`
	MeasuredWindowMS   int64                `json:"measured_window_ms"`
	DrainTimeoutMS     int64                `json:"drain_timeout_ms"`
	MaxStartDelayMS    int64                `json:"max_start_delay_ms"`
	Intervals          []Interval           `json:"intervals"`
	Callers            map[string]CallerSLO `json:"callers"`
	WarmupCount        int                  `json:"warmup_count"`
	WarmupSHA256       string               `json:"warmup_sha256"`
	Requests           []ProjectionRequest  `json:"requests"`
}

// ProjectionRequest retains timing, labels, and deadlines without the request body.
type ProjectionRequest struct {
	ID             string `json:"id"`
	Caller         string `json:"caller"`
	IntervalID     string `json:"interval_id"`
	ArrivalMS      int64  `json:"arrival_ms"`
	Workload       string `json:"workload,omitempty"`
	PrefixID       string `json:"prefix_id,omitempty"`
	PassageGroup   string `json:"passage_group,omitempty"`
	Stream         bool   `json:"stream"`
	TTFTDeadlineMS *int64 `json:"ttft_deadline_ms,omitempty"`
	E2EDeadlineMS  *int64 `json:"e2e_deadline_ms,omitempty"`
}

// WarmupResult records a compact summary of one sequential pre-t0 warm-up request.
type WarmupResult struct {
	ID               string   `json:"id"`
	Caller           string   `json:"caller"`
	Stream           bool     `json:"stream"`
	RequestID        string   `json:"request_id,omitempty"`
	HTTPStatus       *int     `json:"http_status,omitempty"`
	E2EMS            float64  `json:"e2e_ms"`
	PromptTokens     *int64   `json:"prompt_tokens,omitempty"`
	CompletionTokens *int64   `json:"completion_tokens,omitempty"`
	Timings          *Timings `json:"timings,omitempty"`
	ClientStatus     string   `json:"client_status"`
}

// Manifest records provenance, frozen bounds, and generator counters for one run.
type Manifest struct {
	ResultSchemaVersion int            `json:"result_schema_version"`
	ScoringRuleVersion  int            `json:"scoring_rule_version"`
	RunID               string         `json:"run_id"`
	ExperimentID        string         `json:"experiment_id"`
	RepeatID            string         `json:"repeat_id,omitempty"`
	Policy              string         `json:"policy,omitempty"`
	ExecutionOrder      int            `json:"execution_order,omitempty"`
	Split               string         `json:"split"`
	Seed                int64          `json:"seed,omitempty"`
	ScheduleSHA256      string         `json:"schedule_sha256"`
	WarmupSHA256        string         `json:"warmup_sha256"`
	WarmupCount         int            `json:"warmup_count"`
	WarmupCompleted     bool           `json:"warmup_completed"`
	WarmupResults       []WarmupResult `json:"warmup_results,omitempty"`
	TargetURL           string         `json:"target_url"`
	ConnectionPolicy    string         `json:"connection_policy"`
	MaxWorkers          int            `json:"max_workers"`
	MeasuredWindowMS    int64          `json:"measured_window_ms"`
	DrainTimeoutMS      int64          `json:"drain_timeout_ms"`
	MaxStartDelayMS     int64          `json:"max_start_delay_ms"`
	ColdWarmState       string         `json:"cold_warm_state,omitempty"`
	ResetEvidence       string         `json:"reset_evidence,omitempty"`
	ModelRevision       string         `json:"model_revision,omitempty"`
	CodeRevision        string         `json:"code_revision,omitempty"`
	TemplateRevision    string         `json:"template_revision,omitempty"`
	StartedAtUTC        string         `json:"started_at_utc"`
	FinishedAtUTC       string         `json:"finished_at_utc"`
	PeakActiveWorkers   int            `json:"peak_active_workers"`
	ForcedTermination   bool           `json:"forced_termination"`
	ScheduledCount      int            `json:"scheduled_count"`
	ResultCount         int            `json:"result_count"`
	ResultsSHA256       string         `json:"results_sha256"`
}

// Timings captures engine-reported timing fields separately from billing usage counts.
type Timings struct {
	PromptN            *int64   `json:"prompt_n,omitempty"`
	CacheN             *int64   `json:"cache_n,omitempty"`
	PredictedN         *int64   `json:"predicted_n,omitempty"`
	PromptMS           *float64 `json:"prompt_ms,omitempty"`
	PredictedMS        *float64 `json:"predicted_ms,omitempty"`
	PredictedPerSecond *float64 `json:"predicted_per_second,omitempty"`
}

// ResultRow stores one scheduled request's raw client observation using integer ns offsets from t0.
type ResultRow struct {
	RunID              string   `json:"run_id"`
	ID                 string   `json:"id"`
	Caller             string   `json:"caller"`
	IntervalID         string   `json:"interval_id"`
	Workload           string   `json:"workload,omitempty"`
	PrefixID           string   `json:"prefix_id,omitempty"`
	PassageGroup       string   `json:"passage_group,omitempty"`
	Stream             bool     `json:"stream"`
	ScheduledNS        int64    `json:"scheduled_ns"`
	DispatchNS         *int64   `json:"dispatch_ns,omitempty"`
	ActualStartNS      *int64   `json:"actual_start_ns,omitempty"`
	WroteRequestNS     *int64   `json:"wrote_request_ns,omitempty"`
	ResponseHeaderNS   *int64   `json:"response_header_ns,omitempty"`
	ConnReused         *bool    `json:"conn_reused,omitempty"`
	FirstTextNS        *int64   `json:"first_text_ns,omitempty"`
	LastTextNS         *int64   `json:"last_text_ns,omitempty"`
	EndNS              *int64   `json:"end_ns,omitempty"`
	StartLagNS         *int64   `json:"start_lag_ns,omitempty"`
	ContentEventCount  int      `json:"content_event_count"`
	MaxContentGapNS    *int64   `json:"max_content_gap_ns,omitempty"`
	RequestID          string   `json:"request_id,omitempty"`
	HTTPStatus         *int     `json:"http_status,omitempty"`
	RetryAfter         string   `json:"retry_after,omitempty"`
	ErrorCode          string   `json:"error_code,omitempty"`
	ClientStatus       string   `json:"client_status"`
	MissedStartReason  string   `json:"missed_start_reason,omitempty"`
	TransportErrorKind string   `json:"transport_error_kind,omitempty"`
	ProtocolErrorKind  string   `json:"protocol_error_kind,omitempty"`
	FinishReason       string   `json:"finish_reason,omitempty"`
	SawDone            bool     `json:"saw_done"`
	SawNonemptyText    bool     `json:"saw_nonempty_text"`
	SawTerminalError   bool     `json:"saw_terminal_error"`
	PromptTokens       *int64   `json:"prompt_tokens,omitempty"`
	CompletionTokens   *int64   `json:"completion_tokens,omitempty"`
	Timings            *Timings `json:"timings,omitempty"`
	ResponseBytes      int64    `json:"response_bytes"`
	Attempts           *int     `json:"attempts,omitempty"`
}

// SHA256Hex returns the lowercase hexadecimal SHA-256 digest of data.
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// WarmupDigest computes a stable SHA-256 hash over the ordered warm-up request payloads.
func WarmupDigest(warmup []WarmupRequest) string {
	h := sha256.New()
	for _, req := range warmup {
		_, _ = fmt.Fprintf(h, "%s\x00%s\x00", req.ID, req.Caller)
		_, _ = h.Write(bytes.TrimSpace(req.Payload))
		_, _ = h.Write([]byte{'\n'})
	}

	return hex.EncodeToString(h.Sum(nil))
}

// IsValidSHA256 reports whether s is a 64-character lowercase hexadecimal SHA-256 digest.
func IsValidSHA256(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}

	return true
}

// LoadSchedule reads, parses, and validates a schedule JSON file along with its byte SHA-256.
func LoadSchedule(path string) (Schedule, string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Schedule{}, "", fmt.Errorf("read schedule %s: %w", path, err)
	}

	schedule, err := ParseSchedule(raw)
	if err != nil {
		return Schedule{}, "", fmt.Errorf("parse schedule %s: %w", path, err)
	}

	return schedule, SHA256Hex(raw), nil
}

// ParseSchedule strictly decodes, validates, and derives per-request Stream flags from schedule JSON bytes.
func ParseSchedule(raw []byte) (Schedule, error) {
	var schedule Schedule
	if err := decodeStrictJSON(raw, &schedule); err != nil {
		return Schedule{}, fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
	}

	if err := schedule.Validate(); err != nil {
		return Schedule{}, err
	}

	// Derive Stream after pure validation so the payload remains the single source of truth.
	for i := range schedule.Requests {
		stream, _ := ParsePayloadStream(schedule.Requests[i].Payload)
		schedule.Requests[i].Stream = stream
	}

	return schedule, nil
}

// Validate checks schema version, timeline bounds, references, uniqueness, and request payloads without mutating s.
func (s Schedule) Validate() error {
	// Check header versions, identifiers, bounds, intervals, and caller SLOs.
	intervals, err := validateTimelineHeader(timelineHeader{
		schemaVersion:      s.SchemaVersion,
		expectedVersion:    ScheduleSchemaVersion,
		versionField:       "schedule_schema_version",
		scoringRuleVersion: s.ScoringRuleVersion,
		experimentID:       s.ExperimentID,
		split:              s.Split,
		measuredWindowMS:   s.MeasuredWindowMS,
		drainTimeoutMS:     s.DrainTimeoutMS,
		maxStartDelayMS:    s.MaxStartDelayMS,
		intervals:          s.Intervals,
		callers:            s.Callers,
	}, ErrInvalidSchedule)
	if err != nil {
		return err
	}

	// Validate warm-up requests and payloads.
	warmupIDs := make(map[string]struct{}, len(s.Warmup))
	for i := range s.Warmup {
		req := &s.Warmup[i]
		if strings.TrimSpace(req.ID) == "" {
			return fmt.Errorf("%w: warmup[%d] id is required", ErrInvalidSchedule, i)
		}
		if _, dup := warmupIDs[req.ID]; dup {
			return fmt.Errorf("%w: duplicate warmup id %q", ErrInvalidSchedule, req.ID)
		}
		warmupIDs[req.ID] = struct{}{}

		if _, ok := s.Callers[req.Caller]; !ok {
			return fmt.Errorf("%w: warmup %q references unknown caller %q", ErrInvalidSchedule, req.ID, req.Caller)
		}
		if _, err := ParsePayloadStream(req.Payload); err != nil {
			return fmt.Errorf("%w: warmup %q payload: %w", ErrInvalidSchedule, req.ID, err)
		}
	}

	// Validate scheduled requests, references, payload stream flags, and effective deadlines.
	if len(s.Requests) == 0 {
		return fmt.Errorf("%w: at least one scheduled request is required", ErrInvalidSchedule)
	}

	reqIDs := make(map[string]struct{}, len(s.Requests))
	for i := range s.Requests {
		req := &s.Requests[i]
		callerSLO, err := validateRequestRef(requestRef{
			index:      i,
			id:         req.ID,
			caller:     req.Caller,
			intervalID: req.IntervalID,
			arrivalMS:  req.ArrivalMS,
		}, reqIDs, s.Callers, intervals, ErrInvalidSchedule)
		if err != nil {
			return err
		}

		stream, err := ParsePayloadStream(req.Payload)
		if err != nil {
			return fmt.Errorf("%w: request %q payload: %w", ErrInvalidSchedule, req.ID, err)
		}

		if err := validateDeadlines(req.ID, stream, callerSLO, req.TTFTDeadlineMS, req.E2EDeadlineMS, ErrInvalidSchedule); err != nil {
			return err
		}
	}

	return nil
}

// BuildProjection creates a body-free scoring projection linked to scheduleSHA256.
func BuildProjection(schedule Schedule, scheduleSHA256 string) Projection {
	requests := make([]ProjectionRequest, 0, len(schedule.Requests))
	for _, req := range schedule.Requests {
		stream := req.Stream
		if parsed, err := ParsePayloadStream(req.Payload); err == nil {
			stream = parsed
		}

		requests = append(requests, ProjectionRequest{
			ID:             req.ID,
			Caller:         req.Caller,
			IntervalID:     req.IntervalID,
			ArrivalMS:      req.ArrivalMS,
			Workload:       req.Workload,
			PrefixID:       req.PrefixID,
			PassageGroup:   req.PassageGroup,
			Stream:         stream,
			TTFTDeadlineMS: req.TTFTDeadlineMS,
			E2EDeadlineMS:  req.E2EDeadlineMS,
		})
	}

	return Projection{
		SchemaVersion:      ProjectionSchemaVersion,
		ScoringRuleVersion: schedule.ScoringRuleVersion,
		ScheduleSHA256:     scheduleSHA256,
		ExperimentID:       schedule.ExperimentID,
		Split:              schedule.Split,
		Seed:               schedule.Seed,
		MeasuredWindowMS:   schedule.MeasuredWindowMS,
		DrainTimeoutMS:     schedule.DrainTimeoutMS,
		MaxStartDelayMS:    schedule.MaxStartDelayMS,
		Intervals:          slices.Clone(schedule.Intervals),
		Callers:            maps.Clone(schedule.Callers),
		WarmupCount:        len(schedule.Warmup),
		WarmupSHA256:       WarmupDigest(schedule.Warmup),
		Requests:           requests,
	}
}

// LoadProjection reads, parses, and validates a body-free projection JSON file.
func LoadProjection(path string) (Projection, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Projection{}, fmt.Errorf("read projection %s: %w", path, err)
	}

	var proj Projection
	if err := decodeStrictJSON(raw, &proj); err != nil {
		return Projection{}, fmt.Errorf("%w: %w", ErrInvalidProjection, err)
	}

	if err := proj.Validate(); err != nil {
		return Projection{}, err
	}

	return proj, nil
}

// Validate checks schema version, timeline bounds, uniqueness, and caller deadlines without mutating p.
func (p Projection) Validate() error {
	if !IsValidSHA256(p.ScheduleSHA256) && p.SchemaVersion == ProjectionSchemaVersion && p.ScoringRuleVersion == ScoringRuleVersion {
		return fmt.Errorf("%w: schedule_sha256 must be a 64-character lowercase hex SHA-256 digest", ErrInvalidProjection)
	}

	// Validate the same timeline used by the original schedule.
	intervals, err := validateTimelineHeader(timelineHeader{
		schemaVersion:      p.SchemaVersion,
		expectedVersion:    ProjectionSchemaVersion,
		versionField:       "projection_schema_version",
		scoringRuleVersion: p.ScoringRuleVersion,
		experimentID:       p.ExperimentID,
		split:              p.Split,
		measuredWindowMS:   p.MeasuredWindowMS,
		drainTimeoutMS:     p.DrainTimeoutMS,
		maxStartDelayMS:    p.MaxStartDelayMS,
		intervals:          p.Intervals,
		callers:            p.Callers,
	}, ErrInvalidProjection)
	if err != nil {
		return err
	}

	// Check the warm-up summary without needing its request bodies.
	if p.WarmupCount < 0 {
		return fmt.Errorf("%w: warmup_count must be non-negative", ErrInvalidProjection)
	}
	if !IsValidSHA256(p.WarmupSHA256) {
		return fmt.Errorf("%w: warmup_sha256 must be a 64-character lowercase hex SHA-256 digest", ErrInvalidProjection)
	}
	if p.WarmupCount == 0 && p.WarmupSHA256 != WarmupDigest(nil) {
		return fmt.Errorf("%w: warmup_sha256 does not match empty warmup digest", ErrInvalidProjection)
	}
	if len(p.Requests) == 0 {
		return fmt.Errorf("%w: at least one request is required", ErrInvalidProjection)
	}

	// Match each projected arrival to a caller and interval.
	seen := make(map[string]struct{}, len(p.Requests))
	for i, req := range p.Requests {
		callerSLO, err := validateRequestRef(requestRef{
			index:      i,
			id:         req.ID,
			caller:     req.Caller,
			intervalID: req.IntervalID,
			arrivalMS:  req.ArrivalMS,
		}, seen, p.Callers, intervals, ErrInvalidProjection)
		if err != nil {
			return err
		}

		if err := validateDeadlines(req.ID, req.Stream, callerSLO, req.TTFTDeadlineMS, req.E2EDeadlineMS, ErrInvalidProjection); err != nil {
			return err
		}
	}

	return nil
}

// LoadManifest reads and strictly decodes a run manifest JSON file.
func LoadManifest(path string) (Manifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, fmt.Errorf("read manifest %s: %w", path, err)
	}

	var manifest Manifest
	if err := decodeStrictJSON(raw, &manifest); err != nil {
		return Manifest{}, fmt.Errorf("%w: manifest: %w", ErrInvalidArtifact, err)
	}

	return manifest, nil
}

// LoadResults streams path once, hashing raw bytes via io.TeeReader while strictly decoding JSONL rows.
func LoadResults(path string) ([]ResultRow, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", fmt.Errorf("read results %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	hasher := sha256.New()
	reader := io.TeeReader(f, hasher)

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 0, 64*1024), maxJSONLRowBytes)

	var rows []ResultRow
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		var row ResultRow
		if err := decodeStrictJSON(line, &row); err != nil {
			return nil, "", fmt.Errorf("%w: results line %d: %w", ErrInvalidArtifact, lineNum, err)
		}
		rows = append(rows, row)
	}

	if err := scanner.Err(); err != nil {
		return nil, "", fmt.Errorf("%w: scan results %s: %w", ErrInvalidArtifact, path, err)
	}

	return rows, hex.EncodeToString(hasher.Sum(nil)), nil
}

// WriteJSON writes v as indented JSON to path, creating parent directories when needed.
func WriteJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal json for %s: %w", path, err)
	}
	data = append(data, '\n')

	return WriteFileAtomically(path, data)
}

// MarshalJSONL encodes rows as newline-delimited JSON bytes without HTML escaping.
func MarshalJSONL(rows []ResultRow) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)

	for i, row := range rows {
		if err := enc.Encode(row); err != nil {
			return nil, fmt.Errorf("marshal result row %d: %w", i, err)
		}
	}

	return buf.Bytes(), nil
}

// WriteJSONL writes rows as newline-delimited JSON to path and returns its SHA-256 digest.
func WriteJSONL(path string, rows []ResultRow) (string, error) {
	data, err := MarshalJSONL(rows)
	if err != nil {
		return "", err
	}
	if err := WriteFileAtomically(path, data); err != nil {
		return "", err
	}

	return SHA256Hex(data), nil
}

// WriteFileAtomically writes data via a sibling temp file and renames it into place.
func WriteFileAtomically(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create dir %s: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".eval-*")
	if err != nil {
		return fmt.Errorf("create temp file in %s: %w", dir, err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write %s: %w", tmpName, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close %s: %w", tmpName, err)
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return fmt.Errorf("chmod %s: %w", tmpName, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("rename %s to %s: %w", tmpName, path, err)
	}

	cleanup = false

	return nil
}

// ParsePayloadStream verifies the request body is a non-null JSON object and extracts its stream flag.
func ParsePayloadStream(raw json.RawMessage) (bool, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false, fmt.Errorf("payload must be a non-null JSON object")
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil || obj == nil {
		return false, fmt.Errorf("payload must be a JSON object")
	}

	rawStream, ok := obj["stream"]
	if !ok {
		return false, nil
	}

	streamTrimmed := bytes.TrimSpace(rawStream)
	if bytes.Equal(streamTrimmed, []byte("null")) {
		return false, fmt.Errorf("payload stream field must be a boolean")
	}

	var stream bool
	if err := json.Unmarshal(streamTrimmed, &stream); err != nil {
		return false, fmt.Errorf("payload stream field must be a boolean: %w", err)
	}

	return stream, nil
}

// decodeStrictJSON rejects unknown fields and trailing JSON tokens.
func decodeStrictJSON(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		return err
	}

	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("unexpected trailing data")
	}

	return nil
}

type timelineHeader struct {
	schemaVersion      int
	expectedVersion    int
	versionField       string
	scoringRuleVersion int
	experimentID       string
	split              string
	measuredWindowMS   int64
	drainTimeoutMS     int64
	maxStartDelayMS    int64
	intervals          []Interval
	callers            map[string]CallerSLO
}

// validateTimelineHeader checks the shared schedule and projection fields before indexing intervals.
func validateTimelineHeader(h timelineHeader, sentinel error) (map[string]Interval, error) {
	if h.schemaVersion != h.expectedVersion {
		return nil, fmt.Errorf("%w: %s=%d", ErrUnsupportedSchema, h.versionField, h.schemaVersion)
	}
	if h.scoringRuleVersion != ScoringRuleVersion {
		return nil, fmt.Errorf("%w: scoring_rule_version=%d", ErrUnsupportedSchema, h.scoringRuleVersion)
	}
	if strings.TrimSpace(h.experimentID) == "" {
		return nil, fmt.Errorf("%w: experiment_id is required", sentinel)
	}
	if strings.TrimSpace(h.split) == "" {
		return nil, fmt.Errorf("%w: split is required", sentinel)
	}
	if h.measuredWindowMS <= 0 || h.measuredWindowMS > maxSafeDurationMS {
		return nil, fmt.Errorf("%w: measured_window_ms out of range", sentinel)
	}
	if h.drainTimeoutMS < 0 || h.drainTimeoutMS > maxSafeDurationMS-h.measuredWindowMS {
		return nil, fmt.Errorf("%w: drain_timeout_ms out of range", sentinel)
	}
	if h.maxStartDelayMS < 0 || h.maxStartDelayMS > maxSafeDurationMS {
		return nil, fmt.Errorf("%w: max_start_delay_ms out of range", sentinel)
	}

	intervals, err := validateIntervals(h.intervals, h.measuredWindowMS, sentinel)
	if err != nil {
		return nil, err
	}
	if err := validateCallers(h.callers, sentinel); err != nil {
		return nil, err
	}

	return intervals, nil
}

type requestRef struct {
	index      int
	id         string
	caller     string
	intervalID string
	arrivalMS  int64
}

// validateRequestRef binds a unique request to a known caller and interval.
func validateRequestRef(ref requestRef, seen map[string]struct{}, callers map[string]CallerSLO, intervals map[string]Interval, sentinel error) (CallerSLO, error) {
	if strings.TrimSpace(ref.id) == "" {
		return CallerSLO{}, fmt.Errorf("%w: requests[%d] id is required", sentinel, ref.index)
	}
	if _, dup := seen[ref.id]; dup {
		return CallerSLO{}, fmt.Errorf("%w: duplicate request id %q", sentinel, ref.id)
	}
	seen[ref.id] = struct{}{}

	callerSLO, ok := callers[ref.caller]
	if !ok {
		return CallerSLO{}, fmt.Errorf("%w: request %q references unknown caller %q", sentinel, ref.id, ref.caller)
	}
	interval, ok := intervals[ref.intervalID]
	if !ok {
		return CallerSLO{}, fmt.Errorf("%w: request %q references unknown interval %q", sentinel, ref.id, ref.intervalID)
	}
	if ref.arrivalMS < interval.StartMS || ref.arrivalMS >= interval.EndMS {
		return CallerSLO{}, fmt.Errorf("%w: request %q arrival_ms=%d outside interval %q [%d, %d)",
			sentinel, ref.id, ref.arrivalMS, interval.ID, interval.StartMS, interval.EndMS)
	}

	return callerSLO, nil
}

// validateIntervals ensures intervals are unique, non-empty, non-overlapping, and within measuredWindowMS.
func validateIntervals(list []Interval, measuredWindowMS int64, sentinel error) (map[string]Interval, error) {
	if len(list) == 0 {
		return nil, fmt.Errorf("%w: at least one interval is required", sentinel)
	}

	sorted := slices.Clone(list)
	slices.SortFunc(sorted, func(a, b Interval) int {
		if a.StartMS < b.StartMS {
			return -1
		}
		if a.StartMS > b.StartMS {
			return 1
		}
		return 0
	})

	byID := make(map[string]Interval, len(list))
	for i, iv := range sorted {
		if strings.TrimSpace(iv.ID) == "" {
			return nil, fmt.Errorf("%w: interval id is required", sentinel)
		}
		if _, dup := byID[iv.ID]; dup {
			return nil, fmt.Errorf("%w: duplicate interval id %q", sentinel, iv.ID)
		}
		if iv.StartMS < 0 || iv.EndMS <= iv.StartMS {
			return nil, fmt.Errorf("%w: interval %q has invalid range [%d, %d)", sentinel, iv.ID, iv.StartMS, iv.EndMS)
		}
		if iv.EndMS > measuredWindowMS {
			return nil, fmt.Errorf("%w: interval %q end_ms=%d exceeds measured_window_ms=%d",
				sentinel, iv.ID, iv.EndMS, measuredWindowMS)
		}
		if i > 0 && iv.StartMS < sorted[i-1].EndMS {
			return nil, fmt.Errorf("%w: interval %q overlaps %q", sentinel, iv.ID, sorted[i-1].ID)
		}
		byID[iv.ID] = iv
	}

	return byID, nil
}

// validateCallers ensures each caller has positive E2E deadline and valid optional thresholds.
func validateCallers(callers map[string]CallerSLO, sentinel error) error {
	if len(callers) == 0 {
		return fmt.Errorf("%w: at least one caller is required", sentinel)
	}

	for name, slo := range callers {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("%w: caller name is required", sentinel)
		}
		if slo.E2EDeadlineMS <= 0 || slo.E2EDeadlineMS > maxSafeDurationMS {
			return fmt.Errorf("%w: caller %q e2e_deadline_ms out of range", sentinel, name)
		}
		if slo.TTFTDeadlineMS < 0 || slo.TTFTDeadlineMS > maxSafeDurationMS {
			return fmt.Errorf("%w: caller %q ttft_deadline_ms out of range", sentinel, name)
		}
		if slo.MinOnTimeRate < 0 || slo.MinOnTimeRate > 1 {
			return fmt.Errorf("%w: caller %q min_on_time_rate must be in [0, 1]", sentinel, name)
		}
	}

	return nil
}

// validateDeadlines verifies effective deadlines for one request.
func validateDeadlines(id string, stream bool, slo CallerSLO, ttftOverride, e2eOverride *int64, sentinel error) error {
	e2e := slo.E2EDeadlineMS
	if e2eOverride != nil {
		e2e = *e2eOverride
	}
	if e2e <= 0 || e2e > maxSafeDurationMS {
		return fmt.Errorf("%w: request %q e2e_deadline_ms out of range", sentinel, id)
	}

	if stream {
		ttft := slo.TTFTDeadlineMS
		if ttftOverride != nil {
			ttft = *ttftOverride
		}
		if ttft <= 0 || ttft > maxSafeDurationMS {
			return fmt.Errorf("%w: streaming request %q requires ttft_deadline_ms in (0, %d]", sentinel, id, maxSafeDurationMS)
		}
	} else if ttftOverride != nil && (*ttftOverride < 0 || *ttftOverride > maxSafeDurationMS) {
		return fmt.Errorf("%w: request %q ttft_deadline_ms out of range", sentinel, id)
	}

	return nil
}
