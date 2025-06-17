package distributed

import (
	"context"
	"github.com/soyacen/ratelimit/internal/admission"
)

func (l *Limiter) start(ctx context.Context, grant lease) (context.Context, admission.Done, error) {
	if grant.mask == 0 {
		return ctx, nil, nil
	}
	return ctx, admission.Once(func(admission.Result) { l.release(ctx, grant) }), nil
}

func (l *Limiter) release(ctx context.Context, grant lease) {
	op, cancel := l.commandContext(ctx)
	defer cancel()
	_ = releaseScript.Run(op, l.client, []string{grant.permit, grant.global, grant.endpoint}, grant.id).Err()
}
