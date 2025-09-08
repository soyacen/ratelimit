package distributed

import (
	"context"
	"time"

	"github.com/soyacen/ratelimit/internal/admission"
)

func (l *Limiter) start(ctx context.Context, grant lease) (context.Context, admission.Done, error) {
	if grant.mask == 0 {
		return ctx, nil, nil
	}
	handler, cancel := context.WithCancelCause(ctx)
	worker, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.renew(worker, grant, cancel)
	}()
	complete := admission.Once(func(admission.Result) {
		stop()
		cancel(nil)
		<-done
		l.release(ctx, grant)
	})
	return handler, complete, nil
}

func (l *Limiter) renew(ctx context.Context, grant lease, cancel context.CancelCauseFunc) {
	deadline := l.leaseDeadline(grant.start)
	delay := l.ttl / 3
	timer := time.NewTimer(max(0, time.Until(grant.start.Add(delay))))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		start := time.Now()
		if !start.Before(deadline) {
			break
		}
		op, stop := l.commandContext(ctx)
		code, err := renewScript.Run(op, l.client,
			[]string{grant.permit, grant.global, grant.endpoint},
			grant.id, l.ttl.Milliseconds(), grant.mask).Int()
		stop()
		if ctx.Err() != nil {
			return
		}
		if err != nil || code != 1 || !time.Now().Before(deadline) {
			break
		}
		deadline = l.leaseDeadline(start)
		timer.Reset(max(0, time.Until(start.Add(delay))))
	}
	cancel(ErrLeaseLost)
}

func (l *Limiter) leaseDeadline(start time.Time) time.Time {
	// Redis stores expiry in milliseconds. Round conservatively before
	// passing the last confirmed deadline to the handler.
	return start.Add(l.ttl - time.Millisecond)
}

func (l *Limiter) release(ctx context.Context, grant lease) {
	op, cancel := l.commandContext(context.WithoutCancel(ctx))
	defer cancel()
	_ = releaseScript.Run(op, l.client, []string{grant.permit, grant.global, grant.endpoint}, grant.id).Err()
}
