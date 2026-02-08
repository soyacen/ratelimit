package admission

import (
	"context"
	"time"

	"github.com/soyacen/ratelimit/metrics"
)

// Track records an accepted request and ensures its completion runs once.
func Track(ctx context.Context, recorder *metrics.Recorder, limiter, decision string, complete Done) Done {
	if recorder == nil && complete == nil {
		return nil
	}
	recorder.Decision(ctx, limiter, decision)
	started := time.Now()
	return Once(func(result Result) {
		elapsed := time.Since(started)
		if complete != nil {
			complete(result)
		}
		recorder.Duration(ctx, limiter, string(result), elapsed)
	})
}
