package httpapi

import (
	"bytes"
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
