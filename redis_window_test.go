package ratelimit_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/soyacen/ratelimit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRedisWindowMiddleware(t *testing.T) {
	const (
		route   = "GET /orders/{id}"
		health  = "GET /health"
		method  = "/orders.Order/Get"
		probe   = "/orders.Order/Probe"
		address = "192.0.2.1"
	)
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr: server.Addr(), ContextTimeoutEnabled: true, MaxRetries: -1,
	})
	t.Cleanup(func() { _ = client.Close() })
	limit := []ratelimit.WindowLimit{{Window: time.Hour, Requests: 1}}
	l, err := ratelimit.NewRedisWindow(ratelimit.RedisWindowConfig{
		Client: client, Namespace: t.Name(), Endpoints: map[string][]ratelimit.WindowLimit{
			route: limit, health: limit, method: limit, probe: limit,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	handle := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	mux.HandleFunc(route, handle)
	mux.HandleFunc(health, handle)
	handler := ratelimit.NewHttpWithOptions(l, ratelimit.HTTPOptions{
		SkipRoutes: []string{health},
		BusinessKey: func(r *http.Request, endpoint string) string {
			if endpoint != route {
				t.Fatalf("unexpected HTTP endpoint in key extractor: %q", endpoint)
			}
			ip, _, _ := net.SplitHostPort(r.RemoteAddr)
			return ip
		},
	})(mux)
	checkHTTP := func(path, remote string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.RemoteAddr = remote
		handler.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s from %s returned status %d, want %d", path, remote, w.Code, want)
		}
	}
	checkHTTP("/orders/1", address+":9001", http.StatusNoContent)
	checkHTTP("/orders/2", address+":9002", http.StatusTooManyRequests)
	checkHTTP("/orders/1", "192.0.2.2:9001", http.StatusNoContent)
	checkHTTP("/orders/1", "", http.StatusNoContent)
	checkHTTP("/health", address+":9001", http.StatusNoContent)

	intercept := ratelimit.NewGrpcWithOptions(l, ratelimit.GRPCOptions{
		SkipMethods: []string{probe},
		BusinessKey: func(ctx context.Context, req any, fullMethod string) string {
			if ctx != t.Context() || fullMethod != method {
				t.Fatalf("unexpected gRPC context or method in key extractor: %q", fullMethod)
			}
			return req.(string)
		},
	})
	checkGRPC := func(fullMethod, identity string, want codes.Code) {
		t.Helper()
		_, err := intercept(t.Context(), identity, &grpc.UnaryServerInfo{FullMethod: fullMethod},
			func(_ context.Context, req any) (any, error) { return req, nil })
		if got := status.Code(err); got != want {
			t.Fatalf("%s for %q returned %s, want %s", fullMethod, identity, got, want)
		}
	}
	checkGRPC(method, address, codes.OK)
	checkGRPC(method, address, codes.ResourceExhausted)
	checkGRPC(method, "", codes.OK)
	checkGRPC(probe, address, codes.OK)

	server.Close()
	checkHTTP("/orders/1", address+":9001", http.StatusServiceUnavailable)
	checkGRPC(method, address, codes.Unavailable)
}
