package score

import "errors"

// ErrIntegrityFailed means saved run artifacts failed schema, hash, or timeline consistency checks.
var ErrIntegrityFailed = errors.New("eval artifact integrity failed")
