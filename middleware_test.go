package ratelimit_test

import (
	"github.com/soyacen/ratelimit"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHTTPMiddleware(t *testing.T) {
	rules := ratelimit.LocalRules{Version: 1, Endpoints: map[string]ratelimit.Rate{"GET /orders/{id}": {QPS: .001, Burst: 1}}}
	l, err := ratelimit.NewLocal(ratelimit.LocalConfig{Rules: rules})
	if err != nil {
		t.Fatal(err)
	}
	middleware := ratelimit.NewHttp(l)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	for i, want := range []int{http.StatusNoContent, http.StatusTooManyRequests} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/orders/42", nil)
		middleware.ServeHTTP(w, ratelimit.WithHTTPRoute(r, "GET /orders/{id}"))
		if w.Code != want {
			t.Fatalf("request %d returned %d, want %d", i, w.Code, want)
		}
	}
}
