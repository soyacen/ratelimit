package ratelimit

import (
	"context"
	"errors"
	"net/http"
)

// Middleware wraps a standard HTTP handler.
type Middleware = func(http.Handler) http.Handler

// MiddlewareFunc receives the next HTTP handler as an argument.
type MiddlewareFunc = func(http.ResponseWriter, *http.Request, http.HandlerFunc)

// NewHttp adapts a limiter to the standard HTTP middleware signature.
func NewHttp(l Limiter) Middleware {
	run := NewHttpFunc(l)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			run(w, r, next.ServeHTTP)
		})
	}
}

// NewHttpFunc adapts a limiter to an HTTP middleware with an explicit invoker.
// The router should attach a route with WithHTTPRoute.
func NewHttpFunc(l Limiter) MiddlewareFunc {
	return func(w http.ResponseWriter, r *http.Request, next http.HandlerFunc) {
		ctx, _, err := l.Allow(r.Context(), Request{Endpoint: httpRoute(r)})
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
		next(w, r.WithContext(ctx))
	}
}
