package generate

import "errors"

// ErrInvalidConfig means generator flags or profile parameters are invalid.
var ErrInvalidConfig = errors.New("invalid eval generate config")
