package accounting

import (
	"errors"
	"fmt"
)

var (
	// ErrStorageFull means the AOF admission budget is exhausted.
	ErrStorageFull = errors.New("accounting storage budget exhausted")
	// ErrOwnershipLost fences a request whose gateway lease has expired or been replaced.
	ErrOwnershipLost = errors.New("accounting ownership lost")
	// ErrUnavailable means durable recording or its database delivery is unavailable.
	ErrUnavailable = errors.New("durable accounting unavailable")
	// errUnconfirmed means Redis may have applied a write before the reply was lost.
	errUnconfirmed = fmt.Errorf("unconfirmed Redis write: %w", ErrUnavailable)
	// ErrFull means all reserved accounting slots are occupied.
	ErrFull = errors.New("durable accounting queue full")
	// ErrConflict means a request identity already has different immutable accounting.
	ErrConflict = errors.New("conflicting durable accounting")
	// ErrInvalidConfig means queue bounds or Redis persistence settings are unsafe.
	ErrInvalidConfig = errors.New("invalid durable accounting configuration")
)
