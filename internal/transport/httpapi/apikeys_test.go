package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/apikey"
	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/domain"
	emailprovider "github.com/QuDaMyker/notification-service/internal/provider/email"
	"github.com/QuDaMyker/notification-service/internal/service"
	"github.com/QuDaMyker/notification-service/internal/template"
)

func TestHTTPAPI_ServiceAPIKeyCRUDAndAppBinding(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := channel.NewRegistry()
	reg.Register(emailprovider.NewLogSender(discardLog, "no-reply@test.local"))

	eng, err := template.NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	eng.SetStore(template.NewMemoryStore())

	disp := service.NewDispatcher(reg, eng, nil, service.NewMemoryStore(time.Minute), service.RetryPolicy{MaxAttempts: 1}, discardLog)
	auditLog := audit.NewLogger(audit.NewMemoryStore(), discardLog)
	keyMgr := apikey.NewManager(apikey.NewMemoryStore())

	srv := NewServer(disp, auditLog, []string{"legacy-key"}, discardLog, WithAPIKeyManager(keyMgr, []string{"admin-root-key"}))

	// 1. Admin registers an API key for "nutrifit".
	createBody := `{"app_id":"nutrifit","name":"NutriFit Prod"}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/api-keys", bytes.NewBufferString(createBody))
	req.Header.Set("X-API-Key", "admin-root-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/v1/admin/api-keys = %d, body = %s", rec.Code, rec.Body.String())
	}
	var created apikey.CreateResult
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(created.PlaintextKey, "ntf_live_") || created.Key.AppID != "nutrifit" {
		t.Fatalf("unexpected created key: %+v", created)
	}

	// 2. Service uses its key to send a notification; even if it tries to spoof X-App-ID=pazlo,
	//    app_id is enforced as "nutrifit".
	sendBody := `{"app_id":"pazlo","channel":"email","recipient":{"email":"u@example.com"},"template":"welcome","data":{"AppName":"NutriFit","Name":"Danh"}}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications/send", bytes.NewBufferString(sendBody))
	req.Header.Set("X-API-Key", created.PlaintextKey)
	req.Header.Set("X-App-ID", "pazlo")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("service send = %d, body = %s", rec.Code, rec.Body.String())
	}

	// Verify notification history recorded app_id="nutrifit", NOT spoofed "pazlo".
	req = httptest.NewRequest(http.MethodGet, "/api/v1/notifications?app_id=nutrifit", nil)
	req.Header.Set("X-API-Key", "admin-root-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	var listResp struct {
		Count int `json:"count"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &listResp)
	if listResp.Count != 1 {
		t.Fatalf("expected 1 notification under bound app_id=nutrifit, got %d", listResp.Count)
	}

	// 3. Regular service key must be forbidden (403) on /api/v1/admin/*.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/admin/api-keys", nil)
	req.Header.Set("X-API-Key", created.PlaintextKey)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("service key on admin route = %d, want 403", rec.Code)
	}

	// 4. Admin rotates key -> old key rejected (401), new key accepted (200).
	req = httptest.NewRequest(http.MethodPost, "/api/v1/admin/api-keys/"+created.Key.ID+"/rotate", nil)
	req.Header.Set("X-API-Key", "admin-root-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("rotate = %d, body = %s", rec.Code, rec.Body.String())
	}
	var rotated apikey.CreateResult
	_ = json.Unmarshal(rec.Body.Bytes(), &rotated)

	req = httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
	req.Header.Set("X-API-Key", created.PlaintextKey)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("old key after rotate = %d, want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
	req.Header.Set("X-API-Key", rotated.PlaintextKey)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("rotated key = %d, want 200", rec.Code)
	}

	// 5. Admin revokes rotated key -> immediately rejected (401).
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/admin/api-keys/"+rotated.Key.ID, nil)
	req.Header.Set("X-API-Key", "admin-root-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("revoke = %d, want 204", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
	req.Header.Set("X-API-Key", rotated.PlaintextKey)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("revoked key = %d, want 401", rec.Code)
	}
}

func TestHTTPAPI_ServiceAPIKeyMultiBrandSender(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	var capturedFromName string
	captureSender := &captureEmailSender{onSend: func(fromName string) { capturedFromName = fromName }}

	reg := channel.NewRegistry()
	reg.Register(captureSender)

	eng, err := template.NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	disp := service.NewDispatcher(reg, eng, nil, service.NewMemoryStore(time.Minute), service.RetryPolicy{MaxAttempts: 1}, discardLog)
	keyMgr := apikey.NewManager(apikey.NewMemoryStore())

	srv := NewServer(disp, nil, []string{"admin-key"}, discardLog, WithAPIKeyManager(keyMgr, []string{"admin-key"}))

	// Register a key with default_from_name + multiple allowed_from_names.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/api-keys", bytes.NewBufferString(`{
		"app_id": "nutrifit",
		"name": "NutriFit Multi-Brand",
		"default_from_name": "NutriFit",
		"allowed_from_names": ["NutriFit", "NutriFit Coach", "NutriFit Billing"]
	}`))
	req.Header.Set("X-API-Key", "admin-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create key = %d, body = %s", rec.Code, rec.Body.String())
	}
	var created apikey.CreateResult
	_ = json.Unmarshal(rec.Body.Bytes(), &created)

	// 1. Omitting from_name applies key's default_from_name ("NutriFit").
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications/send", bytes.NewBufferString(`{
		"channel": "email",
		"recipient": {"email": "u@example.com"},
		"subject": "Hi",
		"body_text": "Hello"
	}`))
	req.Header.Set("X-API-Key", created.PlaintextKey)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || capturedFromName != "NutriFit" {
		t.Fatalf("default brand: code=%d fromName=%q", rec.Code, capturedFromName)
	}

	// 2. Selecting another allowed brand name ("NutriFit Coach") succeeds.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications/send", bytes.NewBufferString(`{
		"channel": "email",
		"recipient": {"email": "u@example.com"},
		"from_name": "NutriFit Coach",
		"subject": "Coach tip",
		"body_text": "Drink water"
	}`))
	req.Header.Set("X-API-Key", created.PlaintextKey)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || capturedFromName != "NutriFit Coach" {
		t.Fatalf("allowed brand: code=%d fromName=%q", rec.Code, capturedFromName)
	}

	// 3. Using an unauthorized brand name ("Fake Brand") is rejected with 400.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications/send", bytes.NewBufferString(`{
		"channel": "email",
		"recipient": {"email": "u@example.com"},
		"from_name": "Fake Brand",
		"subject": "Spoof",
		"body_text": "Nope"
	}`))
	req.Header.Set("X-API-Key", created.PlaintextKey)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unauthorized brand: code=%d, want 400", rec.Code)
	}
}

type captureEmailSender struct {
	onSend func(fromName string)
}

func (c *captureEmailSender) Channel() domain.Channel { return domain.ChannelEmail }
func (c *captureEmailSender) Name() string            { return "capture" }
func (c *captureEmailSender) Send(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	if c.onSend != nil {
		c.onSend(msg.FromName)
	}
	return domain.SendResult{NotificationID: msg.NotificationID, Status: domain.StatusSent}, nil
}
