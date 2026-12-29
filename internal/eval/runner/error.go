package runner

import "errors"

var (
	// ErrInvalidConfig means runner configuration flags or target details are invalid.
	ErrInvalidConfig = errors.New("invalid eval runner config")
	// ErrWarmupFailed means one or more warm-up requests did not complete before the measured window.
	ErrWarmupFailed = errors.New("eval warmup failed")
)
