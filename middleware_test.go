package ratelimit_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/soyacen/ratelimit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type allowFunc func(context.Context, ratelimit.Request) (context.Context, ratelimit.Done, error)

func (f allowFunc) Allow(ctx context.Context, req ratelimit.Request) (context.Context, ratelimit.Done, error) {
	return f(ctx, req)
}

func TestMiddlewareMapsAdmissionErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		http int
		grpc codes.Code
	}{
		{"limited", ratelimit.ErrLimited, http.StatusTooManyRequests, codes.ResourceExhausted},
		{"unavailable", ratelimit.ErrUnavailable, http.StatusServiceUnavailable, codes.Unavailable},
		{"canceled", context.Canceled, http.StatusRequestTimeout, codes.Canceled},
		{"deadline", context.DeadlineExceeded, http.StatusRequestTimeout, codes.DeadlineExceeded},
		{"unexpected", errors.New("backend failure"), http.StatusInternalServerError, codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limiter := allowFunc(func(context.Context, ratelimit.Request) (context.Context, ratelimit.Done, error) {
				return nil, nil, fmt.Errorf("private backend detail: %w", tt.err)
			})

			w := httptest.NewRecorder()
			ratelimit.NewHttpFunc(limiter)(w, httptest.NewRequest(http.MethodGet, "/test", nil),
				func(http.ResponseWriter, *http.Request) { t.Fatal("HTTP handler ran after admission failed") })
			if w.Code != tt.http || w.Body.String() != http.StatusText(tt.http)+"\n" {
				t.Fatalf("HTTP response = %d %q, want %d and its public status text", w.Code, w.Body.String(), tt.http)
			}

			response, err := ratelimit.NewGrpc(limiter)(t.Context(), nil, &grpc.UnaryServerInfo{},
				func(context.Context, any) (any, error) {
					t.Fatal("gRPC handler ran after admission failed")
					return nil, nil
				})
			if response != nil || status.Code(err) != tt.grpc {
				t.Fatalf("gRPC response = %v, %v, want nil, %v", response, err, tt.grpc)
			}
			if tt.grpc != codes.Canceled && tt.grpc != codes.DeadlineExceeded &&
				strings.Contains(status.Convert(err).Message(), "private backend detail") {
				t.Fatalf("gRPC exposed a backend error: %v", err)
			}
		})
	}
}

var errLeaseLost = errors.New("lease lost")

type handlerContextKey struct{}

func TestHTTPCompletionOutcomeAndContext(t *testing.T) {
	tests := []struct {
		name   string
		code   int
		cancel bool
		panic  bool
		want   ratelimit.Result
	}{
		{"success", http.StatusNoContent, false, false, ratelimit.Success},
		{"client error", http.StatusNotFound, false, false, ratelimit.Success},
		{"server error", http.StatusBadGateway, false, false, ratelimit.Failure},
		{"lease canceled", http.StatusBadGateway, true, false, ratelimit.Canceled},
		{"panic", 0, false, true, ratelimit.Panic},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var outcomes []ratelimit.Result
			var cancel context.CancelCauseFunc
			limiter := allowFunc(func(ctx context.Context, req ratelimit.Request) (context.Context, ratelimit.Done, error) {
				if req.Endpoint != "GET /orders/{id}" {
					t.Fatalf("received endpoint %q", req.Endpoint)
				}
				ctx, cancel = context.WithCancelCause(context.WithValue(ctx, handlerContextKey{}, "lease"))
				t.Cleanup(func() { cancel(nil) })
				return ctx, func(result ratelimit.Result) { outcomes = append(outcomes, result) }, nil
			})
			run := func() {
				r := httptest.NewRequest(http.MethodGet, "/orders/42", nil)
				r.Pattern = "GET /orders/{id}"
				w := httptest.NewRecorder()
				ratelimit.NewHttpFunc(limiter)(w, r, func(w http.ResponseWriter, r *http.Request) {
					if r.Context().Value(handlerContextKey{}) != "lease" {
						t.Fatal("handler did not receive the limiter context")
					}
					if tt.cancel {
						cancel(errLeaseLost)
						if !errors.Is(context.Cause(r.Context()), errLeaseLost) {
							t.Fatal("handler context did not receive lease cancellation")
						}
					}
					if tt.panic {
						panic("handler panic")
					}
					w.WriteHeader(tt.code)
				})
				if w.Code != tt.code {
					t.Fatalf("response = %d, want %d", w.Code, tt.code)
				}
			}
			if tt.panic {
				func() {
					defer func() {
						if got := recover(); got != "handler panic" {
							t.Errorf("recovered %v, want original handler panic", got)
						}
					}()
					run()
				}()
			} else {
				run()
			}
			if len(outcomes) != 1 || outcomes[0] != tt.want {
				t.Fatalf("completion outcomes = %v, want [%s]", outcomes, tt.want)
			}
		})
	}
}

func TestGRPCCompletionOutcomeAndContext(t *testing.T) {
	tests := []struct {
		name       string
		handlerErr error
		cancel     bool
		track      bool
		want       ratelimit.Result
	}{
		{"untracked", nil, false, false, ""},
		{"success", nil, false, true, ratelimit.Success},
		{"client error", status.Error(codes.InvalidArgument, "invalid order"), false, true, ratelimit.Success},
		{"server error", status.Error(codes.Unavailable, "orders service down"), false, true, ratelimit.Failure},
		{"handler canceled", status.Error(codes.Canceled, "canceled"), false, true, ratelimit.Canceled},
		{"lease canceled", nil, true, true, ratelimit.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var outcomes []ratelimit.Result
			var cancel context.CancelCauseFunc
			const method = "/orders.Service/Get"
			limiter := allowFunc(func(ctx context.Context, req ratelimit.Request) (context.Context, ratelimit.Done, error) {
				if req.Endpoint != method {
					t.Fatalf("received endpoint %q, want %q", req.Endpoint, method)
				}
				ctx, cancel = context.WithCancelCause(context.WithValue(ctx, handlerContextKey{}, "lease"))
				t.Cleanup(func() { cancel(nil) })
				if !tt.track {
					return ctx, nil, nil
				}
				return ctx, func(result ratelimit.Result) { outcomes = append(outcomes, result) }, nil
			})
			response, err := ratelimit.NewGrpc(limiter)(t.Context(), "order request", &grpc.UnaryServerInfo{FullMethod: method},
				func(ctx context.Context, req any) (any, error) {
					if ctx.Value(handlerContextKey{}) != "lease" || req != "order request" {
						t.Fatal("handler did not receive the limiter context and the RPC input")
					}
					if tt.cancel {
						cancel(errLeaseLost)
						if !errors.Is(context.Cause(ctx), errLeaseLost) {
							t.Fatal("handler context did not receive lease cancellation")
						}
					}
					return "order response", tt.handlerErr
				})
			if response != "order response" || err != tt.handlerErr {
				t.Fatalf("response = %v, %v, want the original handler result", response, err)
			}
			if tt.track && (len(outcomes) != 1 || outcomes[0] != tt.want) || !tt.track && len(outcomes) != 0 {
				t.Fatalf("completion outcomes = %v, want %q (tracked: %v)", outcomes, tt.want, tt.track)
			}
		})
	}
}

func TestAIMDMiddlewareSharesOneBucketAcrossEndpoints(t *testing.T) {
	settings := ratelimit.DefaultAIMDSettings()
	settings.InitialQPS, settings.MinQPS = 0.001, 0.001
	settings.Burst = 1
	limiter, err := ratelimit.NewAIMD(ratelimit.AIMDConfig{
		Settings: settings, CPUUsage: func() (float64, bool) { return 0, false },
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := limiter.Allow(ctx, ratelimit.Request{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission = %v", err)
	}

	handler := ratelimit.NewHttp(limiter)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	for _, call := range []struct {
		path string
		want int
	}{
		{"/orders", http.StatusNoContent},
		{"/reports", http.StatusTooManyRequests},
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, call.path, nil))
		if w.Code != call.want {
			t.Fatalf("%s response = %d, want %d", call.path, w.Code, call.want)
		}
	}
}
