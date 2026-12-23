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

func TestHTTPAPI_AuditLogs_AllRequestsAndTraceID(t *testing.T) {
	srv, _ := setupTestServer(t, []string{"super-secret-api-key"})

	const customTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"

	// 0. Healthz should NOT create audit log noise.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz = %d", rec.Code)
	}

	// 1. Unauthorized service request must still be audited with trace_id.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/channels", nil)
	req.Header.Set("traceparent", "00-"+customTraceID+"-00f067aa0ba902b7-01")
	req.Header.Set("X-App-ID", "rogue-service")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized status = %d, want 401", rec.Code)
	}
	if got := rec.Header().Get("X-Trace-ID"); got != customTraceID {
		t.Fatalf("X-Trace-ID header = %q, want %q", got, customTraceID)
	}

	// 2. Successful notification send with X-Trace-ID
	sendBody := `{"channel":"email","recipient":{"email":"user@example.com"},"template":"welcome","data":{"AppName":"NutriFit","Name":"Danh"}}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications/send", bytes.NewBufferString(sendBody))
	req.Header.Set("X-API-Key", "super-secret-api-key")
	req.Header.Set("X-App-ID", "nutrifit")
	req.Header.Set("X-Trace-ID", customTraceID)
	req.Header.Set("X-Request-ID", "req_audit_test_1")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("send status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 3. Read request (GET /api/v1/templates) must also be audited.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/templates", nil)
	req.Header.Set("X-API-Key", "super-secret-api-key")
	req.Header.Set("X-App-ID", "nutrifit")
	req.Header.Set("X-Trace-ID", customTraceID)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/templates = %d", rec.Code)
	}

	// 4. Failed template upsert (invalid syntax)
	badTmpl := `{"app_id":"nutrifit","channel":"email","name":"broken","body_html":"{{.Bad"}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/templates", bytes.NewBufferString(badTmpl))
	req.Header.Set("X-API-Key", "super-secret-api-key")
	req.Header.Set("X-Trace-ID", customTraceID)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad template status = %d, want 422", rec.Code)
	}

	// 5. Query audit logs by trace_id (should have 4 entries: 401 channels, send, list templates, failed template upsert).
	req = httptest.NewRequest(http.MethodGet, "/api/v1/audit-logs?trace_id="+customTraceID, nil)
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
	if resp.Count != 4 {
		t.Fatalf("expected 4 audit logs for trace_id (no double logging, no healthz noise), got %d: %+v", resp.Count, resp.AuditLogs)
	}

	// 6. Query notifications by trace_id.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/notifications?trace_id="+customTraceID, nil)
	req.Header.Set("X-API-Key", "super-secret-api-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/notifications?trace_id = %d", rec.Code)
	}
	var notifResp struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &notifResp); err != nil {
		t.Fatal(err)
	}
	if notifResp.Count != 1 {
		t.Fatalf("expected 1 notification for trace_id, got %d", notifResp.Count)
	}
}
