package main

import "fmt"

// requestCleanupError reports handlers that outlived the bounded cleanup window.
type requestCleanupError struct {
	active int
	cause  error
}

// Error reports how many handlers outlived cleanup.
func (e *requestCleanupError) Error() string {
	return fmt.Sprintf("request cleanup timed out with %d active handlers", e.active)
}

// Unwrap preserves the underlying cause for error inspection.
func (e *requestCleanupError) Unwrap() error { return e.cause }

// keyCreateError retains a command failure cause without printing private diagnostics.
type keyCreateError struct {
	cause error
}

// Error hides private key creation diagnostics.
func (e *keyCreateError) Error() string {
	return "key creation failed"
}

// Unwrap preserves the underlying cause for error inspection.
func (e *keyCreateError) Unwrap() error {
	return e.cause
}

// configError preserves a parsing cause without exposing supplied configuration.
type configError struct {
	cause error
}

// Error hides raw configuration values.
func (e *configError) Error() string { return "invalid configuration" }

// Unwrap preserves the underlying cause for error inspection.
func (e *configError) Unwrap() error { return e.cause }
