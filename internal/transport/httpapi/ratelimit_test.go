package httpapi

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/channel"
	emailprovider "github.com/QuDaMyker/notification-service/internal/provider/email"
	"github.com/QuDaMyker/notification-service/internal/ratelimit"
	"github.com/QuDaMyker/notification-service/internal/service"
	"github.com/QuDaMyker/notification-service/internal/template"
)

func TestHTTPAPI_RateLimitPerAppAndHeaders(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := channel.NewRegistry()
	reg.Register(emailprovider.NewLogSender(discardLog, "no-reply@test.local"))

	eng, err := template.NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	disp := service.NewDispatcher(reg, eng, nil, service.NewMemoryStore(time.Minute), service.RetryPolicy{MaxAttempts: 1}, discardLog)

	srv := NewServer(disp, nil, []string{"key-1"}, discardLog, WithRateLimiter(ratelimit.New(1, 2)))

	// 1st and 2nd request for nutrifit succeed.
	for i := 1; i <= 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
		req.Header.Set("X-API-Key", "key-1")
		req.Header.Set("X-App-ID", "nutrifit")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d = %d, want 200", i, rec.Code)
		}
		if rec.Header().Get("X-RateLimit-Limit") != "2" {
			t.Fatalf("missing X-RateLimit-Limit header")
		}
	}

	// 3rd immediate request for nutrifit must return 429 with Retry-After.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
	req.Header.Set("X-API-Key", "key-1")
	req.Header.Set("X-App-ID", "nutrifit")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd request = %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("expected Retry-After header on 429")
	}

	// Another app (pazlo) has its own bucket and must still succeed.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
	req.Header.Set("X-API-Key", "key-1")
	req.Header.Set("X-App-ID", "pazlo")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("pazlo request = %d, want 200 (isolated bucket)", rec.Code)
	}

	// /healthz must bypass rate limit completely.
	for i := 0; i < 5; i++ {
		req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("healthz %d = %d, want 200", i, rec.Code)
		}
	}
}
