// Package ratelimit provides independently configurable local and distributed
// limiters and adapters for HTTP and gRPC Unary handlers.
package ratelimit

import (
	"github.com/soyacen/ratelimit/adaptive"
	"github.com/soyacen/ratelimit/distributed"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/local"
	"github.com/soyacen/ratelimit/rediswindow"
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
	ErrLeaseLost   = distributed.ErrLeaseLost
)

type (
	LocalConfig        = local.Config
	RedisConfig        = distributed.Config
	RedisWindowConfig  = rediswindow.Config
	BBRConfig          = adaptive.BBRConfig
	BBRSettings        = adaptive.BBRSettings
	BBRRejectionError  = adaptive.BBRRejectionError
	BBRRejectionReason = adaptive.BBRRejectionReason
	AIMDConfig         = adaptive.AIMDConfig
	AIMDSettings       = adaptive.AIMDSettings
)

const (
	BBRHardMax        = adaptive.BBRHardMax
	BBRCPUUnavailable = adaptive.BBRCPUUnavailable
	BBRWarmup         = adaptive.BBRWarmup
	BBRAdaptive       = adaptive.BBRAdaptive
)

// NewLocal creates an independent instance-local token bucket limiter.
func NewLocal(cfg LocalConfig) (*local.Limiter, error) {
	return local.New(cfg)
}

// NewBBR creates an instance-wide adaptive concurrency limiter.
func NewBBR(cfg BBRConfig) (*adaptive.BBR, error) {
	return adaptive.NewBBR(cfg)
}

// DefaultBBRSettings returns the default BBR tuning.
func DefaultBBRSettings() BBRSettings {
	return adaptive.DefaultBBRSettings()
}

// CgroupCPUUsage returns normalized CPU usage for the current Linux cgroup.
// It reports unavailable until there is a fresh sample and on other platforms.
func CgroupCPUUsage() (usage float64, available bool) {
	return adaptive.CgroupCPUUsage()
}

// NewAIMD creates an instance-wide adaptive rate limiter with its own token bucket.
func NewAIMD(cfg AIMDConfig) (*adaptive.AIMD, error) {
	return adaptive.NewAIMD(cfg)
}

// DefaultAIMDSettings returns the default AIMD tuning.
func DefaultAIMDSettings() AIMDSettings {
	return adaptive.DefaultAIMDSettings()
}

// NewRedis creates an independent Redis cluster concurrency limiter.
func NewRedis(cfg RedisConfig) (*distributed.Limiter, error) {
	return distributed.New(cfg)
}

// NewRedisWindow creates a Redis limiter that counts admissions in rolling
// windows for each endpoint and business value across service instances.
func NewRedisWindow(cfg RedisWindowConfig) (*rediswindow.Limiter, error) {
	return rediswindow.New(cfg)
}

var (
	_ Limiter = (*local.Limiter)(nil)
	_ Limiter = (*adaptive.BBR)(nil)
	_ Limiter = (*adaptive.AIMD)(nil)
	_ Limiter = (*distributed.Limiter)(nil)
	_ Limiter = (*rediswindow.Limiter)(nil)
)
