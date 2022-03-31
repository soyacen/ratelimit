// limiters and adapters for HTTP and gRPC Unary handlers.
package ratelimit

import (
	"github.com/soyacen/ratelimit/internal/admission"
)

// Limiter reserves capacity before calling a handler. On success callers
// pass the returned context to the handler and invoke Done when it exits.
type Limiter = admission.Limiter

type (
	Result = admission.Result
	Done   = admission.Done
)

const (
	Success  = admission.Success
	Failure  = admission.Failure
	Canceled = admission.Canceled
	Panic    = admission.Panic
)

var (
	ErrLimited     = admission.ErrLimited
	ErrUnavailable = admission.ErrUnavailable
)
