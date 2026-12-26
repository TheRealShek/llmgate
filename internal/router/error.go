package router

import "errors"

// ErrNoBackend means no configured backend is eligible under health and circuit state.
var ErrNoBackend = errors.New("no healthy backend")

// ErrBackendUnavailable identifies an interrupted selection that may move once
// to another backend. It is distinct from finding no eligible backend at all.
var ErrBackendUnavailable = errors.New("selected backend became unavailable")
