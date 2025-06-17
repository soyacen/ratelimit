package ratelimit

import (
	"context"
	"errors"
	"net/http"

	"github.com/felixge/httpsnoop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Middleware wraps a standard HTTP handler.
type Middleware = func(http.Handler) http.Handler

// MiddlewareFunc receives the next HTTP handler as an argument.
type MiddlewareFunc = func(http.ResponseWriter, *http.Request, http.HandlerFunc)

// NewHttp adapts a limiter to the standard HTTP middleware signature.
func NewHttp(l Limiter) Middleware {
	run := NewHttpFunc(l)
	return func(next http.Handler) http.Handler {
		resolver, resolvesRoute := next.(httpPatternResolver)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if resolvesRoute && httpRoute(r) == "" {
				if _, pattern := resolver.Handler(r); pattern != "" {
					r = WithHTTPRoute(r, pattern)
				}
			}
			run(w, r, next.ServeHTTP)
		})
	}
}

// NewHttpFunc adapts a limiter to an HTTP middleware with an explicit invoker.
// The router should set Request.Pattern or attach a route with WithHTTPRoute.
func NewHttpFunc(l Limiter) MiddlewareFunc {
	return func(w http.ResponseWriter, r *http.Request, next http.HandlerFunc) {
		ctx, done, err := l.Allow(r.Context(), Request{Endpoint: httpRoute(r)})
		if err != nil {
			code := http.StatusInternalServerError
			switch {
			case errors.Is(err, ErrLimited):
				code = http.StatusTooManyRequests
			case errors.Is(err, ErrUnavailable):
				code = http.StatusServiceUnavailable
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				code = http.StatusRequestTimeout
			}
			http.Error(w, http.StatusText(code), code)
			return
		}
		request := r.WithContext(ctx)
		if done == nil {
			next(w, request)
			return
		}
		result := Panic
		defer func() { done(result) }()
		recorded := httpsnoop.CaptureMetricsFn(w, func(writer http.ResponseWriter) { next(writer, request) })
		switch {
		case ctx.Err() != nil:
			result = Canceled
		case recorded.Code >= 500:
			result = Failure
		default:
			result = Success
		}
	}
}

// NewGrpc adapts a limiter to a server-side unary interceptor.
func NewGrpc(l Limiter) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		ctx, done, err := l.Allow(ctx, Request{Endpoint: info.FullMethod})
		if err != nil {
			switch {
			case errors.Is(err, ErrLimited):
				return nil, status.Error(codes.ResourceExhausted, "rate limit exceeded")
			case errors.Is(err, ErrUnavailable):
				return nil, status.Error(codes.Unavailable, "limiter unavailable")
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				return nil, status.FromContextError(err).Err()
			default:
				return nil, status.Error(codes.Internal, "rate limiter failed")
			}
		}
		if done == nil {
			return next(ctx, req)
		}
		result := Panic
		defer func() { done(result) }()
		response, handlerErr := next(ctx, req)
		switch {
		case ctx.Err() != nil, status.Code(handlerErr) == codes.Canceled:
			result = Canceled
		default:
			switch status.Code(handlerErr) {
			case codes.Unknown, codes.DeadlineExceeded, codes.Internal, codes.Unavailable, codes.DataLoss:
				result = Failure
			default:
				result = Success
			}
		}
		return response, handlerErr
	}
}
