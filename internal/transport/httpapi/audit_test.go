package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/audit"
)

func TestHTTPAPI_AuditLogs(t *testing.T) {
	srv, _ := setupTestServer(t, []string{"super-secret-api-key"})

	// 1. Trigger a notification send
	sendBody := `{"channel":"email","recipient":{"email":"user@example.com"},"template":"welcome","data":{"AppName":"NutriFit","Name":"Danh"}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications/send", bytes.NewBufferString(sendBody))
	req.Header.Set("X-API-Key", "super-secret-api-key")
	req.Header.Set("X-App-ID", "nutrifit")
	req.Header.Set("X-Request-ID", "req_audit_test_1")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("send status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 2. Trigger a failed template upsert (invalid syntax)
	badTmpl := `{"app_id":"nutrifit","channel":"email","name":"broken","body_html":"{{.Bad"}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/templates", bytes.NewBufferString(badTmpl))
	req.Header.Set("X-API-Key", "super-secret-api-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad template status = %d, want 422", rec.Code)
	}

	// 3. Query audit logs
	req = httptest.NewRequest(http.MethodGet, "/api/v1/audit-logs?actor_app_id=nutrifit", nil)
	req.Header.Set("X-API-Key", "super-secret-api-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/audit-logs = %d, body = %s", rec.Code, rec.Body.String())
	}

	// Raw API key must NEVER appear in audit logs.
	if strings.Contains(rec.Body.String(), "super-secret-api-key") {
		t.Fatalf("raw API key leaked into audit logs!")
	}

	var resp struct {
		Count     int           `json:"count"`
		AuditLogs []audit.Entry `json:"audit_logs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal audit logs: %v", err)
	}
	if resp.Count != 2 {
		t.Fatalf("expected 2 audit logs, got %d: %+v", resp.Count, resp.AuditLogs)
	}

	// Filter by outcome=failure
	req = httptest.NewRequest(http.MethodGet, "/api/v1/audit-logs?action=template.upsert&outcome=failure", nil)
	req.Header.Set("X-API-Key", "super-secret-api-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("filtered audit logs = %d", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Count != 1 || resp.AuditLogs[0].Outcome != audit.OutcomeFailure {
		t.Fatalf("expected 1 failed template.upsert audit log, got %+v", resp)
	}
	if !strings.HasPrefix(resp.AuditLogs[0].ActorKeyHash, "key_") {
		t.Errorf("expected hashed key prefix key_, got %q", resp.AuditLogs[0].ActorKeyHash)
	}
}
