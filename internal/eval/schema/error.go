package schema

import "errors"

var (
	// ErrInvalidSchedule means a schedule file violates required fields, bounds, or references.
	ErrInvalidSchedule = errors.New("invalid eval schedule")
	// ErrInvalidProjection means a scoring projection is incomplete or internally inconsistent.
	ErrInvalidProjection = errors.New("invalid eval projection")
	// ErrInvalidArtifact means a manifest or JSONL results file cannot be trusted or parsed.
	ErrInvalidArtifact = errors.New("invalid eval artifact")
	// ErrUnsupportedSchema means a file declares a schema or scoring-rule version this binary does not support.
	ErrUnsupportedSchema = errors.New("unsupported eval schema version")
)
