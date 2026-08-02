package ratelimit

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/felixge/httpsnoop"
	"github.com/soyacen/ratelimit/adaptive"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Middleware wraps a standard HTTP handler.
type Middleware = func(http.Handler) http.Handler

// MiddlewareFunc receives the next HTTP handler as an argument.
type MiddlewareFunc = func(http.ResponseWriter, *http.Request, http.HandlerFunc)

// HTTPOptions customizes admission for an HTTP middleware.
type HTTPOptions struct {
	// SkipRoutes lists exact registered route templates, including any method prefix.
	SkipRoutes []string
	// Skip can bypass requests that do not match SkipRoutes. route is empty if unresolved.
	Skip func(r *http.Request, route string) bool
	// BusinessKey extracts an identity for business-value limits after Skip checks.
	// Return an empty string when the identity is unavailable.
	BusinessKey func(r *http.Request, route string) string
	// RetryAfter specifies the retry hint for rejected requests with status 429.
	RetryAfter time.Duration
	// OnRejected receives an admission error and its default HTTP status. It
	// returns true if it wrote a response, or false to use the default response.
	OnRejected func(w http.ResponseWriter, r *http.Request, route string, err error, statusCode int) bool
}

// GRPCOptions customizes admission for a gRPC server-side unary interceptor.
type GRPCOptions struct {
	// SkipMethods lists exact full RPC method names, including the leading slash.
	SkipMethods []string
	// Skip can bypass calls that do not match SkipMethods.
	Skip func(ctx context.Context, fullMethod string) bool
	// BusinessKey extracts an identity for business-value limits after Skip checks.
	// Return an empty string when the identity is unavailable.
	BusinessKey func(ctx context.Context, req any, fullMethod string) string
	// RetryAfter specifies the RetryInfo delay for ResourceExhausted.
	RetryAfter time.Duration
	// OnRejected receives an admission error and its default gRPC status. A
	// nil or OK result uses the default, including its configured retry hint.
	OnRejected func(ctx context.Context, fullMethod string, err error, defaultStatus *status.Status) *status.Status
}

// NewHttp adapts a limiter to the standard HTTP middleware signature.
func NewHttp(l Limiter) Middleware {
	return NewHttpWithOptions(l, HTTPOptions{})
}

// NewHttpWithOptions adapts a limiter to configurable standard HTTP middleware.
func NewHttpWithOptions(l Limiter, opts HTTPOptions) Middleware {
	run := NewHttpFuncWithOptions(l, opts)
	needsRoute := true
	switch l.(type) {
	case *adaptive.BBR, *adaptive.AIMD:
		// These limiters admit against a single instance-wide policy. Leave
		// routing to ServeHTTP unless an option needs the matched template.
		needsRoute = len(opts.SkipRoutes) != 0 || opts.Skip != nil || opts.BusinessKey != nil || opts.OnRejected != nil
	}
	return func(next http.Handler) http.Handler {
		resolver, resolvesRoute := next.(httpPatternResolver)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if needsRoute && resolvesRoute && httpRoute(r) == "" {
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
	return NewHttpFuncWithOptions(l, HTTPOptions{})
}

// NewHttpFuncWithOptions adapts a limiter to configurable HTTP middleware with
// an explicit invoker. The router supplies the stable route key.
func NewHttpFuncWithOptions(l Limiter, opts HTTPOptions) MiddlewareFunc {
	skipped := skippedEndpoints(opts.SkipRoutes)
	var retryAfter string
	if opts.RetryAfter > 0 {
		retryAfter = strconv.FormatInt(int64((opts.RetryAfter-1)/time.Second)+1, 10)
	}
	return func(w http.ResponseWriter, r *http.Request, next http.HandlerFunc) {
		route := httpRoute(r)
		if _, skip := skipped[route]; skip || opts.Skip != nil && opts.Skip(r, route) {
			next(w, r)
			return
		}
		input := Request{Endpoint: route}
		if opts.BusinessKey != nil {
			input.BusinessKey = opts.BusinessKey(r, route)
		}
		ctx, done, err := l.Allow(r.Context(), input)
		if err != nil {
			code := http.StatusInternalServerError
			switch {
			case errors.Is(err, ErrLimited):
				code = http.StatusTooManyRequests
				if retryAfter != "" {
					w.Header().Set("Retry-After", retryAfter)
				}
			case errors.Is(err, ErrUnavailable):
				code = http.StatusServiceUnavailable
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				code = http.StatusRequestTimeout
			}
			if opts.OnRejected != nil && opts.OnRejected(w, r, route, err, code) {
				return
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
	return NewGrpcWithOptions(l, GRPCOptions{})
}

// NewGrpcWithOptions adapts a limiter to a configurable server-side unary interceptor.
func NewGrpcWithOptions(l Limiter, opts GRPCOptions) grpc.UnaryServerInterceptor {
	skipped := skippedEndpoints(opts.SkipMethods)
	limited := status.New(codes.ResourceExhausted, "rate limit exceeded")
	if opts.RetryAfter > 0 {
		withRetry, err := limited.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(opts.RetryAfter)})
		if err == nil {
			limited = withRetry
		}
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		method := info.FullMethod
		if _, skip := skipped[method]; skip || opts.Skip != nil && opts.Skip(ctx, method) {
			return next(ctx, req)
		}
		input := Request{Endpoint: method}
		if opts.BusinessKey != nil {
			input.BusinessKey = opts.BusinessKey(ctx, req, method)
		}
		admitted, done, err := l.Allow(ctx, input)
		if err != nil {
			var rejected *status.Status
			switch {
			case errors.Is(err, ErrLimited):
				rejected = limited
			case errors.Is(err, ErrUnavailable):
				rejected = status.New(codes.Unavailable, "limiter unavailable")
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				rejected = status.FromContextError(err)
			default:
				rejected = status.New(codes.Internal, "rate limiter failed")
			}
			if opts.OnRejected != nil {
				if custom := opts.OnRejected(ctx, method, err, rejected); custom != nil && custom.Code() != codes.OK {
					rejected = custom
				}
			}
			return nil, rejected.Err()
		}
		if done == nil {
			return next(admitted, req)
		}
		result := Panic
		defer func() { done(result) }()
		response, handlerErr := next(admitted, req)
		switch {
		case admitted.Err() != nil, status.Code(handlerErr) == codes.Canceled:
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

func skippedEndpoints(endpoints []string) map[string]struct{} {
	if len(endpoints) == 0 {
		return nil
	}
	skipped := make(map[string]struct{}, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint != "" {
			skipped[endpoint] = struct{}{}
		}
	}
	return skipped
}
