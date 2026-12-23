package httpapi

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/apikey"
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

func TestHTTPAPI_PerServiceDynamicRateLimit(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := channel.NewRegistry()
	reg.Register(emailprovider.NewLogSender(discardLog, "no-reply@test.local"))

	eng, err := template.NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	disp := service.NewDispatcher(reg, eng, nil, service.NewMemoryStore(time.Minute), service.RetryPolicy{MaxAttempts: 1}, discardLog)
	keyMgr := apikey.NewManager(apikey.NewMemoryStore())

	// Global default is 50 rps / 100 burst.
	srv := NewServer(disp, nil, []string{"admin-key"}, discardLog,
		WithAPIKeyManager(keyMgr, []string{"admin-key"}),
		WithRateLimiter(ratelimit.New(50, 100)),
	)

	// Register a public service key with a tight quota: 1 rps / 2 burst.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/api-keys", bytes.NewBufferString(`{
		"app_id": "public-landing",
		"name": "Public Contact Form",
		"rate_limit_rps": 1,
		"rate_limit_burst": 2
	}`))
	req.Header.Set("X-API-Key", "admin-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create public key = %d, body = %s", rec.Code, rec.Body.String())
	}
	var pubKey apikey.CreateResult
	_ = json.Unmarshal(rec.Body.Bytes(), &pubKey)

	// 1st & 2nd requests succeed with X-RateLimit-Limit: 2.
	for i := 1; i <= 2; i++ {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
		r.Header.Set("X-API-Key", pubKey.PlaintextKey)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		if w.Code != http.StatusOK || w.Header().Get("X-RateLimit-Limit") != "2" {
			t.Fatalf("public req %d: code=%d limit=%q", i, w.Code, w.Header().Get("X-RateLimit-Limit"))
		}
	}

	// 3rd request for public-landing must hit 429 even though global burst is 100.
	r := httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
	r.Header.Set("X-API-Key", pubKey.PlaintextKey)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd public request = %d, want 429", w.Code)
	}
}
