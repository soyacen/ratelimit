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

			response, err := ratelimit.NewGrpc(limiter)(context.Background(), nil, &grpc.UnaryServerInfo{},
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
