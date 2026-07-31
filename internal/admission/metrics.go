package admission

import (
	"context"
	"sync"
	"time"

	"github.com/soyacen/ratelimit/metrics"
)

// Track records an accepted request and ensures its completion runs once.
func Track(ctx context.Context, recorder *metrics.Recorder, limiter, decision string, complete Done) Done {
	var once sync.Once
	if recorder == nil {
		if complete == nil {
			return nil
		}
		return func(result Result) {
			once.Do(func() { complete(result) })
		}
	}
	recorder.Decision(ctx, limiter, decision)
	recorder.InFlight(ctx, limiter, 1)
	started := time.Now()
	return func(result Result) {
		once.Do(func() {
			elapsed := time.Since(started)
			if complete != nil {
				complete(result)
			}
			recorder.InFlight(ctx, limiter, -1)
			recorder.Duration(ctx, limiter, string(result), elapsed)
		})
	}
}
