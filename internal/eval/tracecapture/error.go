package tracecapture

import "errors"

var (
	// ErrLineTooLarge indicates a trace SSE line exceeded the fixed per-line byte bound.
	ErrLineTooLarge = errors.New("trace SSE line too large")
	// ErrInvalidJSON indicates a trace SSE data payload failed JSON decoding.
	ErrInvalidJSON = errors.New("trace SSE invalid JSON")
)
