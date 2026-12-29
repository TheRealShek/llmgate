package evidence

import "errors"

// ErrInvalidConfig means evidence sampler flags or target URLs are invalid.
var ErrInvalidConfig = errors.New("invalid eval evidence config")
