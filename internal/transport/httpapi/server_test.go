package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/domain"
	emailprovider "github.com/QuDaMyker/notification-service/internal/provider/email"
	"github.com/QuDaMyker/notification-service/internal/service"
	"github.com/QuDaMyker/notification-service/internal/template"
	"github.com/QuDaMyker/notification-service/internal/transport/broker"
)

func setupTestServer(t *testing.T, apiKeys []string) (*Server, *broker.MemoryBroker) {
	t.Helper()
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	reg := channel.NewRegistry()
	reg.Register(emailprovider.NewLogSender(discardLog, "no-reply@test.local"))

	eng, err := template.NewEngine("")
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	eng.SetStore(template.NewMemoryStore())

	memBroker := broker.NewMemoryBroker(2, 16, discardLog)
	disp := service.NewDispatcher(reg, eng, memBroker, service.NewMemoryStore(time.Minute), service.RetryPolicy{
		MaxAttempts:    2,
		InitialBackoff: 5 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
	}, discardLog)

	if err := memBroker.Start(context.Background(), disp.Process); err != nil {
		t.Fatalf("Start broker: %v", err)
	}
	t.Cleanup(func() { _ = memBroker.Close() })

	auditLog := audit.NewLogger(audit.NewMemoryStore(), discardLog)
	return NewServer(disp, auditLog, apiKeys, discardLog), memBroker
}

func TestHTTPAPI_AuthAndHealth(t *testing.T) {
	srv, _ := setupTestServer(t, []string{"secret-123"})

	// Health endpoint must be public.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", rec.Code)
	}

	// Protected endpoint without key must return 401.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/templates", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/v1/templates without key = %d, want 401", rec.Code)
	}

	// Protected endpoint with valid X-API-Key must return 200.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/templates", nil)
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/templates with key = %d, want 200", rec.Code)
	}
}

func TestHTTPAPI_SendSyncAndAsyncAndPreview(t *testing.T) {
	srv, memBroker := setupTestServer(t, []string{"secret-123"})

	// 1. Preview template
	previewBody := `{"channel":"email","template":"otp","data":{"AppName":"NutriFit","Code":"654321","ExpiresIn":"5 minutes"}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/templates/preview", bytes.NewBufferString(previewBody))
	req.Header.Set("X-API-Key", "secret-123")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("preview status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 2. Sync send
	sendBody := `{
		"channel": "email",
		"recipient": {"email": "danh@example.com"},
		"template": "welcome",
		"data": {"AppName": "NutriFit", "Name": "Danh"}
	}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications/send", bytes.NewBufferString(sendBody))
	req.Header.Set("Authorization", "Bearer secret-123")
	req.Header.Set("X-Idempotency-Key", "idem-sync-1")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("sync send status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var syncRes domain.SendResult
	if err := json.Unmarshal(rec.Body.Bytes(), &syncRes); err != nil {
		t.Fatalf("unmarshal sync result: %v", err)
	}
	if syncRes.Status != domain.StatusSent {
		t.Fatalf("expected StatusSent, got %s", syncRes.Status)
	}

	// 3. Async send
	asyncBody := `{
		"channel": "email",
		"recipient": {"email": "async@example.com"},
		"template": "otp",
		"data": {"AppName": "Pazlo", "Code": "999888", "ExpiresIn": "3m"},
		"async": true
	}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications/send", bytes.NewBufferString(asyncBody))
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("async send status = %d, want 202, body = %s", rec.Code, rec.Body.String())
	}
	var asyncRes domain.SendResult
	if err := json.Unmarshal(rec.Body.Bytes(), &asyncRes); err != nil {
		t.Fatalf("unmarshal async result: %v", err)
	}

	// Drain broker so background worker finishes.
	_ = memBroker.Close()

	// 4. Query status
	req = httptest.NewRequest(http.MethodGet, "/api/v1/notifications/"+asyncRes.NotificationID, nil)
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var finalRes domain.SendResult
	if err := json.Unmarshal(rec.Body.Bytes(), &finalRes); err != nil {
		t.Fatalf("unmarshal final result: %v", err)
	}
	if finalRes.Status != domain.StatusSent {
		t.Fatalf("expected StatusSent after async drain, got %s", finalRes.Status)
	}

	// 5. List history
	req = httptest.NewRequest(http.MethodGet, "/api/v1/notifications?channel=email&status=sent", nil)
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/notifications = %d, body = %s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("unmarshal list response: %v", err)
	}
	if listResp.Count < 2 {
		t.Fatalf("expected at least 2 notifications in history, got %d", listResp.Count)
	}

	// 6. List delivery attempts for sync notification
	req = httptest.NewRequest(http.MethodGet, "/api/v1/notifications/"+syncRes.NotificationID+"/attempts", nil)
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /attempts = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 7. Get admin metrics
	req = httptest.NewRequest(http.MethodGet, "/api/v1/admin/metrics?window=24h", nil)
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/admin/metrics = %d, body = %s", rec.Code, rec.Body.String())
	}
	var metrics service.MetricsReport
	if err := json.Unmarshal(rec.Body.Bytes(), &metrics); err != nil {
		t.Fatalf("unmarshal metrics: %v", err)
	}
	if metrics.Window != "24h" || metrics.Summary.Total < 2 || metrics.Summary.Sent < 2 {
		t.Fatalf("unexpected metrics summary: %+v", metrics.Summary)
	}
}
