package schema

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseScheduleValidation(t *testing.T) {
	valid := `{
		"schedule_schema_version": 1,
		"scoring_rule_version": 2,
		"experiment_id": "exp-1",
		"split": "tuning",
		"measured_window_ms": 1000,
		"drain_timeout_ms": 500,
		"max_start_delay_ms": 20,
		"intervals": [{"id": "base", "start_ms": 0, "end_ms": 1000}],
		"callers": {"dev": {"ttft_deadline_ms": 200, "e2e_deadline_ms": 800, "min_on_time_rate": 0.9}},
		"warmup": [{"id": "w1", "caller": "dev", "payload": {"model": "m", "stream": true, "messages": []}}],
		"requests": [{"id": "r1", "caller": "dev", "interval_id": "base", "arrival_ms": 0, "payload": {"model": "m", "stream": true, "messages": []}}]
	}`

	sched, err := ParseSchedule([]byte(valid))
	if err != nil {
		t.Fatalf("expected valid schedule, got %v", err)
	}
	if !sched.Requests[0].Stream {
		t.Fatalf("expected stream flag derived as true")
	}

	// Validate must stay pure and leave caller structs untouched.
	unparsed := sched
	unparsed.Requests = append([]ScheduledRequest(nil), sched.Requests...)
	unparsed.Requests[0].Stream = false
	if err := unparsed.Validate(); err != nil {
		t.Fatalf("expected Validate to accept payload with stream=true, got %v", err)
	}
	if unparsed.Requests[0].Stream {
		t.Fatalf("expected Validate not to mutate Request.Stream")
	}

	proj := BuildProjection(unparsed, SHA256Hex([]byte(valid)))
	if err := proj.Validate(); err != nil {
		t.Fatalf("expected valid projection, got %v", err)
	}
	if !proj.Requests[0].Stream {
		t.Fatalf("expected BuildProjection to derive stream=true from payload")
	}
	if proj.WarmupCount != 1 || proj.WarmupSHA256 == "" {
		t.Fatalf("unexpected warmup metadata: count=%d sha=%q", proj.WarmupCount, proj.WarmupSHA256)
	}

	cases := []struct {
		name    string
		mutate  func(string) string
		wantErr error
	}{
		{
			name: "unsupported schema version",
			mutate: func(s string) string {
				return strings.Replace(s, `"schedule_schema_version": 1`, `"schedule_schema_version": 2`, 1)
			},
			wantErr: ErrUnsupportedSchema,
		},
		{
			name: "unknown field rejected",
			mutate: func(s string) string {
				return strings.Replace(s, `"split": "tuning",`, `"split": "tuning", "bogus": 1,`, 1)
			},
			wantErr: ErrInvalidSchedule,
		},
		{
			name: "overlapping intervals",
			mutate: func(s string) string {
				return strings.Replace(s, `[{"id": "base", "start_ms": 0, "end_ms": 1000}]`,
					`[{"id": "a", "start_ms": 0, "end_ms": 600}, {"id": "b", "start_ms": 500, "end_ms": 1000}]`, 1)
			},
			wantErr: ErrInvalidSchedule,
		},
		{
			name:    "arrival outside interval",
			mutate:  func(s string) string { return strings.Replace(s, `"arrival_ms": 0`, `"arrival_ms": 1000`, 1) },
			wantErr: ErrInvalidSchedule,
		},
		{
			name: "duplicate request id",
			mutate: func(s string) string {
				req := `{"id": "r1", "caller": "dev", "interval_id": "base", "arrival_ms": 0, "payload": {"model": "m", "stream": true, "messages": []}}`
				return strings.Replace(s, req, req+", "+req, 1)
			},
			wantErr: ErrInvalidSchedule,
		},
		{
			name:    "missing ttft deadline for streaming request",
			mutate:  func(s string) string { return strings.Replace(s, `"ttft_deadline_ms": 200, `, ``, 1) },
			wantErr: ErrInvalidSchedule,
		},
		{
			name: "unknown caller",
			mutate: func(s string) string {
				return strings.Replace(s, `"caller": "dev", "interval_id"`, `"caller": "ghost", "interval_id"`, 1)
			},
			wantErr: ErrInvalidSchedule,
		},
		{
			name: "null payload rejected",
			mutate: func(s string) string {
				return strings.Replace(s, `{"model": "m", "stream": true, "messages": []}`, `null`, 2)
			},
			wantErr: ErrInvalidSchedule,
		},
		{
			name:    "null stream rejected",
			mutate:  func(s string) string { return strings.Replace(s, `"stream": true`, `"stream": null`, 2) },
			wantErr: ErrInvalidSchedule,
		},
		{
			name: "duration overflow rejected",
			mutate: func(s string) string {
				return strings.Replace(s, `"measured_window_ms": 1000`, `"measured_window_ms": 9223372036854775807`, 1)
			},
			wantErr: ErrInvalidSchedule,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseSchedule([]byte(tc.mutate(valid)))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err=%v, want errors.Is(%v)", err, tc.wantErr)
			}
		})
	}

	badProj := proj
	badProj.ScheduleSHA256 = "x"
	if !errors.Is(badProj.Validate(), ErrInvalidProjection) {
		t.Fatalf("expected invalid schedule_sha256 rejected")
	}
}

func TestLoadResultsHashesRawBytesWhileStreaming(t *testing.T) {
	rows := []ResultRow{
		{RunID: "r1", ID: "req-1", Caller: "dev", IntervalID: "i1", ClientStatus: ClientStatusOK},
		{RunID: "r1", ID: "req-2", Caller: "dev", IntervalID: "i1", ClientStatus: ClientStatusMissedStart},
	}
	encoded, err := MarshalJSONL(rows)
	if err != nil {
		t.Fatalf("MarshalJSONL: %v", err)
	}
	withBlank := append([]byte("\n"), encoded...)
	path := filepath.Join(t.TempDir(), "results.jsonl")
	if err := os.WriteFile(path, withBlank, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	got, sha, err := LoadResults(path)
	if err != nil {
		t.Fatalf("LoadResults: %v", err)
	}
	if len(got) != 2 || got[0].ID != "req-1" || got[1].ID != "req-2" {
		t.Fatalf("unexpected rows: %+v", got)
	}
	if want := SHA256Hex(withBlank); sha != want {
		t.Fatalf("sha=%s, want %s", sha, want)
	}

	badPath := filepath.Join(t.TempDir(), "bad.jsonl")
	if err := os.WriteFile(badPath, []byte(`{"id":"ok"}`+"\n"+`{bad}`+"\n"), 0o644); err != nil {
		t.Fatalf("WriteFile bad: %v", err)
	}
	if _, _, err := LoadResults(badPath); !errors.Is(err, ErrInvalidArtifact) {
		t.Fatalf("got err=%v, want ErrInvalidArtifact", err)
	}
}
