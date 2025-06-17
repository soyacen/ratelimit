package ratelimit

import (
	"context"
	"net/http"
)

type httpRouteKey struct{}

// WithHTTPRoute sets the stable rule key provided by a custom router.
// Use a registered route template such as "GET /orders/{id}".
func WithHTTPRoute(r *http.Request, endpoint string) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), httpRouteKey{}, endpoint))
}

func httpRoute(r *http.Request) string {
	if endpoint, ok := r.Context().Value(httpRouteKey{}).(string); ok && endpoint != "" {
		return endpoint
	}
	return r.Pattern
}

// A ServeMux can resolve the pattern before dispatch when NewHttp wraps it.
type httpPatternResolver interface {
	Handler(*http.Request) (http.Handler, string)
}
