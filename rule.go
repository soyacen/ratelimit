package ratelimit

import (
	"github.com/soyacen/ratelimit/distributed"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/local"
	"github.com/soyacen/ratelimit/rediswindow"
)

type (
	// Request is the input to an admission decision.
	Request = admission.Request
	// Rate defines tokens per second and burst capacity.
	Rate = local.Rate
	// LocalRules defines global and endpoint-specific rate limits.
	LocalRules = local.Rules
	// RedisLimit defines a distributed concurrency ceiling and optional fallback.
	RedisLimit = distributed.Limit
	// RedisRules defines global and endpoint-specific cluster concurrency limits.
	RedisRules = distributed.Rules
	// WindowLimit defines the maximum request count in a rolling window.
	WindowLimit = rediswindow.WindowLimit
)
