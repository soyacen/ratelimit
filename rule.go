package ratelimit

import (
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/local"
)

type (
	// Request is the input to an admission decision.
	Request = admission.Request
	// Rate defines tokens per second and burst capacity.
	Rate = local.Rate
	// LocalRules defines global and endpoint-specific rate limits.
	LocalRules = local.Rules
)
