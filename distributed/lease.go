package distributed

import (
	"context"
	"time"

	"github.com/soyacen/ratelimit/internal/admission"
)

func (l *Limiter) start(ctx context.Context, endpoint string, grant lease) (context.Context, admission.Done, error) {
	l.track(endpoint, 1)
	if grant.mask == 0 {
		return ctx, admission.Track(ctx, l.metrics, "redis", "allowed", func(admission.Result) {
			l.track(endpoint, -1)
		}), nil
	}
	handler, cancel := context.WithCancelCause(ctx)
	worker, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.renew(worker, grant, cancel)
	}()
	complete := admission.Track(handler, l.metrics, "redis", "allowed", func(admission.Result) {
		defer l.track(endpoint, -1)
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
		op, stop := context.WithDeadline(ctx, minTime(deadline, start.Add(l.timeout)))
		code, err := renewScript.Run(op, l.client,
			[]string{grant.permit, grant.global, grant.endpoint},
			grant.id, l.ttl.Milliseconds(), grant.mask).Int()
		stop()
		if ctx.Err() != nil {
			return
		}
		if !time.Now().Before(deadline) || (err == nil && code != 1) {
			break
		}
		if err != nil {
			l.metrics.Lease(ctx, "renew_error")
			timer.Reset(min(time.Until(deadline), delay/4))
			continue
		}
		l.metrics.Lease(ctx, "renewed")
		deadline = l.leaseDeadline(start)
		timer.Reset(max(0, time.Until(start.Add(delay))))
	}
	cancel(ErrLeaseLost)
	l.metrics.Lease(ctx, "lost")
}

func (l *Limiter) leaseDeadline(start time.Time) time.Time {
	// Redis stores expiry in milliseconds. Round conservatively before
	// passing the last confirmed deadline to the handler.
	return start.Add(l.ttl - time.Millisecond)
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (l *Limiter) release(ctx context.Context, grant lease) {
	op, cancel := l.commandContext(context.WithoutCancel(ctx))
	defer cancel()
	err := releaseScript.Run(op, l.client, []string{grant.permit, grant.global, grant.endpoint}, grant.id).Err()
	if err != nil {
		l.metrics.Lease(op, "release_error")
	} else {
		l.metrics.Lease(op, "released")
	}
}
