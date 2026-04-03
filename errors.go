package scheduler

import "errors"

var (
	ErrJobNotFound     = errors.New("job not found")
	ErrLeaseConflict   = errors.New("lease conflict")
	ErrHandlerNotFound = errors.New("handler not found")
	ErrDuplicateJobID  = errors.New("duplicate job id")
	ErrInvalidJobState = errors.New("invalid job state")
	ErrDuplicateKey    = errors.New("duplicate idempotency key")
	ErrStoreRequired   = errors.New("store is required")
)
