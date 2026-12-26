package quota

import (
	"errors"
	"time"
)

var (
	// ErrUnavailable identifies a failed quota dependency or unsupported accounting state.
	ErrUnavailable = errors.New("token quota unavailable")
	// ErrCountingBackendUnavailable identifies transport/read failures or HTTP 5xx
	// from prompt counting, before a shared token reservation can be created.
	ErrCountingBackendUnavailable = errors.New("prompt counting backend unavailable")
	// ErrInvalidRequest identifies request options incompatible with exact token accounting.
	ErrInvalidRequest = errors.New("unsupported quota request")
	// ErrInvalidLimit identifies limits outside the exact Redis integer range.
	ErrInvalidLimit = errors.New("invalid token quota")
)

// Exhausted reports the wait until the next UTC budget, not guaranteed future admission.
type Exhausted struct{ RetryAfter time.Duration }

// Error identifies daily quota exhaustion.
func (e *Exhausted) Error() string { return "daily token quota exhausted" }
