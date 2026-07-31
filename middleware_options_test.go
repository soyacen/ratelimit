package ratelimit_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/soyacen/ratelimit"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHTTPOptionsSkipUsesResolvedRoutes(t *testing.T) {
	var admitted []string
	limiter := allowFunc(func(ctx context.Context, req ratelimit.Request) (context.Context, ratelimit.Done, error) {
		admitted = append(admitted, req.Endpoint)
		return ctx, nil, nil
	})
	next := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	mux := http.NewServeMux()
	mux.HandleFunc("GET /events/{id}", next)
	mux.HandleFunc("POST /events/{id}", next)
	handler := ratelimit.NewHttpWithOptions(limiter, ratelimit.HTTPOptions{
		SkipRoutes: []string{"GET /events/{id}"},
	})(mux)
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(method, "/events/42", nil))
		if w.Code != http.StatusNoContent {
			t.Fatalf("%s returned %d", method, w.Code)
		}
	}

	r := httptest.NewRequest(http.MethodGet, "/checks/42", nil)
	r.Pattern = "GET /incorrect"
	r = ratelimit.WithHTTPRoute(r, "GET /checks/{id}")
	invoke := ratelimit.NewHttpFuncWithOptions(limiter, ratelimit.HTTPOptions{
		SkipRoutes: []string{""},
		Skip:       func(_ *http.Request, route string) bool { return route == "GET /checks/{id}" },
	})
	invoke(httptest.NewRecorder(), r, next)
	invoke(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/unresolved", nil), next)
	if len(admitted) != 2 || admitted[0] != "POST /events/{id}" || admitted[1] != "" {
		t.Fatalf("admitted = %v, want only the POST and unresolved routes", admitted)
	}
}

type countingMux struct {
	*http.ServeMux
	lookups int
}

func (m *countingMux) Handler(r *http.Request) (http.Handler, string) {
	m.lookups++
	return m.ServeMux.Handler(r)
}

func TestHTTPAdaptiveAdapterOnlyResolvesRoutesForOptions(t *testing.T) {
	limiter, err := ratelimit.NewBBR(ratelimit.BBRConfig{
		CPUUsage: func() (float64, bool) { return 0, false },
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := &countingMux{ServeMux: http.NewServeMux()}
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") != "42" {
			t.Fatalf("path parameters missing: %v", r.PathValue("id"))
		}
		w.WriteHeader(http.StatusNoContent)
	})
	for _, tt := range []struct {
		options ratelimit.HTTPOptions
		lookups int
	}{
		{},
		{options: ratelimit.HTTPOptions{SkipRoutes: []string{"GET /jobs/{id}"}}, lookups: 1},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/jobs/42", nil)
		ratelimit.NewHttpWithOptions(limiter, tt.options)(mux).ServeHTTP(w, r)
		if w.Code != http.StatusNoContent || mux.lookups != tt.lookups {
			t.Fatalf("status = %d, route lookups = %d, want %d", w.Code, mux.lookups, tt.lookups)
		}
	}
}

func TestHTTPOptionsRejection(t *testing.T) {
	for _, tt := range []struct {
		name   string
		cause  error
		delay  time.Duration
		code   int
		retry  string
		custom bool
	}{
		{"rounded retry", ratelimit.ErrLimited, 1500 * time.Millisecond, http.StatusTooManyRequests, "2", false},
		{"subsecond retry", ratelimit.ErrLimited, time.Millisecond, http.StatusTooManyRequests, "1", true},
		{"disabled retry", ratelimit.ErrLimited, -time.Second, http.StatusTooManyRequests, "", false},
		{"unavailable", ratelimit.ErrUnavailable, time.Second, http.StatusServiceUnavailable, "", false},
		{"custom timeout", context.DeadlineExceeded, time.Second, http.StatusRequestTimeout, "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cause := fmt.Errorf("admission failed: %w", tt.cause)
			limiter := allowFunc(func(context.Context, ratelimit.Request) (context.Context, ratelimit.Done, error) {
				return nil, nil, cause
			})
			observed := false
			invoke := ratelimit.NewHttpFuncWithOptions(limiter, ratelimit.HTTPOptions{
				RetryAfter: tt.delay,
				OnRejected: func(w http.ResponseWriter, _ *http.Request, route string, err error, code int) bool {
					observed = true
					if route != "/test" || err != cause || code != tt.code || w.Header().Get("Retry-After") != tt.retry {
						t.Fatalf("unexpected callback arguments: %q, %v, %d, %v", route, err, code, w.Header())
					}
					if tt.custom {
						w.WriteHeader(code)
						_, _ = w.Write([]byte("custom"))
					}
					return tt.custom
				},
			})
			r := httptest.NewRequest(http.MethodGet, "/test", nil)
			r.Pattern = "/test"
			w := httptest.NewRecorder()
			invoke(w, r, func(http.ResponseWriter, *http.Request) { t.Fatal("unexpected handler call") })
			body := http.StatusText(tt.code) + "\n"
			if tt.custom {
				body = "custom"
			}
			if !observed || w.Code != tt.code || w.Header().Get("Retry-After") != tt.retry || w.Body.String() != body {
				t.Fatalf("observed = %t, response = %d, %v, %q", observed, w.Code, w.Header(), w.Body.String())
			}
		})
	}
}

func TestGRPCOptionsSkipUsesFullMethod(t *testing.T) {
	const health = "/grpc.health.v1.Health/Check"
	const other = "/private.Health/Check"
	var admitted []string
	limiter := allowFunc(func(ctx context.Context, req ratelimit.Request) (context.Context, ratelimit.Done, error) {
		admitted = append(admitted, req.Endpoint)
		return ctx, nil, nil
	})
	ctx := t.Context()
	intercept := ratelimit.NewGrpcWithOptions(limiter, ratelimit.GRPCOptions{
		SkipMethods: []string{health},
		Skip: func(input context.Context, method string) bool {
			if input != ctx {
				t.Fatal("Skip received a different context")
			}
			return method == "/admin.Service/Probe"
		},
	})
	for _, method := range []string{health, other, "/admin.Service/Probe"} {
		response, err := intercept(ctx, "request", &grpc.UnaryServerInfo{FullMethod: method}, func(input context.Context, req any) (any, error) {
			if input != ctx || req != "request" {
				t.Fatal("handler did not receive original context and request")
			}
			return "response", nil
		})
		if response != "response" || err != nil {
			t.Fatalf("%s returned %v, %v", method, response, err)
		}
	}
	if len(admitted) != 1 || admitted[0] != other {
		t.Fatalf("admitted = %v, want [%s]", admitted, other)
	}
}

func TestGRPCOptionsRejection(t *testing.T) {
	const method = "/orders.Service/Get"
	const delay = 125*time.Millisecond + time.Nanosecond
	for _, tt := range []struct {
		name   string
		cause  error
		code   codes.Code
		custom *status.Status
	}{
		{"default retry", ratelimit.ErrLimited, codes.ResourceExhausted, nil},
		{"OK falls back", ratelimit.ErrLimited, codes.ResourceExhausted, status.New(codes.OK, "ignored")},
		{"custom status", ratelimit.ErrLimited, codes.ResourceExhausted, status.New(codes.ResourceExhausted, "custom")},
		{"unavailable", ratelimit.ErrUnavailable, codes.Unavailable, nil},
		{"deadline", context.DeadlineExceeded, codes.DeadlineExceeded, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			cause := fmt.Errorf("admission failed: %w", tt.cause)
			limiter := allowFunc(func(context.Context, ratelimit.Request) (context.Context, ratelimit.Done, error) {
				return nil, nil, cause
			})
			checkRetry := func(reply *status.Status, want bool) {
				t.Helper()
				details := reply.Details()
				if !want && len(details) == 0 {
					return
				}
				if !want || len(details) != 1 {
					t.Fatalf("retry details = %v, expected hint: %t", details, want)
				}
				hint, ok := details[0].(*errdetails.RetryInfo)
				if !ok || hint.GetRetryDelay().AsDuration() != delay {
					t.Fatalf("unexpected retry detail: %v", details[0])
				}
			}
			observed := false
			intercept := ratelimit.NewGrpcWithOptions(limiter, ratelimit.GRPCOptions{
				RetryAfter: delay,
				OnRejected: func(input context.Context, fullMethod string, err error, fallback *status.Status) *status.Status {
					observed = true
					if input != ctx || fullMethod != method || err != cause || fallback.Code() != tt.code {
						t.Fatalf("unexpected callback arguments: %q, %v, %v", fullMethod, err, fallback)
					}
					checkRetry(fallback, errors.Is(cause, ratelimit.ErrLimited))
					return tt.custom
				},
			})
			response, err := intercept(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
				t.Fatal("unexpected handler call")
				return nil, nil
			})
			reply := status.Convert(err)
			if !observed || response != nil || reply.Code() != tt.code {
				t.Fatalf("observed = %t, response = %v, %v", observed, response, reply)
			}
			usesCustom := tt.custom != nil && tt.custom.Code() != codes.OK
			if usesCustom && reply.Message() != tt.custom.Message() {
				t.Fatalf("unexpected custom message: %q", reply.Message())
			}
			checkRetry(reply, !usesCustom && tt.cause == ratelimit.ErrLimited)
		})
	}
}
