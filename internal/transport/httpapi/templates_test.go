package httpapi

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/template"
)

func TestHTTPAPI_TemplateCRUD_MultipartAndJSON(t *testing.T) {
	srv, _ := setupTestServer(t, []string{"secret-123"})

	// 1. Upload a long HTML template via multipart/form-data
	var mpBuf bytes.Buffer
	writer := multipart.NewWriter(&mpBuf)
	_ = writer.WriteField("app_id", "nutrifit")
	_ = writer.WriteField("channel", "email")
	_ = writer.WriteField("name", "daily_digest")
	_ = writer.WriteField("locale", "vi")
	_ = writer.WriteField("subject", "Tổng kết ngày của {{.Name}}")
	htmlPart, err := writer.CreateFormFile("body_html", "daily_digest.html")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = htmlPart.Write([]byte(`<!DOCTYPE html><html><body><h1>Xin chào {{.Name}}</h1><p>Calories: {{.Calories}}</p></body></html>`))
	txtPart, err := writer.CreateFormFile("body_text", "daily_digest.txt")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = txtPart.Write([]byte(`Xin chào {{.Name}}, Calories: {{.Calories}}`))
	_ = writer.Close()

	req := httptest.NewRequest(http.MethodPost, "/api/v1/templates", &mpBuf)
	req.Header.Set("X-API-Key", "secret-123")
	req.Header.Set("Content-Type", writer.FormDataContentType())
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST multipart /api/v1/templates = %d, body = %s", rec.Code, rec.Body.String())
	}
	var created template.StoredTemplate
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal created template: %v", err)
	}
	if created.ID == "" || created.Version != 1 || created.AppID != "nutrifit" {
		t.Fatalf("unexpected created template: %+v", created)
	}

	// 2. Get template by ID
	req = httptest.NewRequest(http.MethodGet, "/api/v1/templates/"+created.ID, nil)
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/templates/%s = %d, body = %s", created.ID, rec.Code, rec.Body.String())
	}

	// 3. Preview saved app-specific template
	previewBody := `{"app_id":"nutrifit","channel":"email","template":"daily_digest","locale":"vi","data":{"Name":"Danh","Calories":1850}}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/templates/preview", bytes.NewBufferString(previewBody))
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("preview saved template = %d, body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "1850") {
		t.Fatalf("expected rendered calories in preview: %s", rec.Body.String())
	}

	// 4. Update template via JSON + body_html_base64
	updatedHTML := base64.StdEncoding.EncodeToString([]byte(`<h1>Updated {{.Name}}</h1>`))
	updateBody := `{"subject":"Updated {{.Name}}","body_html_base64":"` + updatedHTML + `","body_text":"Updated {{.Name}}"}`
	req = httptest.NewRequest(http.MethodPut, "/api/v1/templates/"+created.ID, bytes.NewBufferString(updateBody))
	req.Header.Set("X-API-Key", "secret-123")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /api/v1/templates/%s = %d, body = %s", created.ID, rec.Code, rec.Body.String())
	}
	var updated template.StoredTemplate
	if err := json.Unmarshal(rec.Body.Bytes(), &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Version != 2 || !strings.Contains(updated.BodyHTML, "Updated") {
		t.Fatalf("unexpected updated template: %+v", updated)
	}

	// 5. Inline draft preview
	draftBody := `{"subject":"Draft {{.Name}}","body_html":"<p>Hi {{.Name}}</p>","data":{"Name":"Pazlo"}}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/templates/preview", bytes.NewBufferString(draftBody))
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Draft Pazlo") {
		t.Fatalf("draft preview = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 6. Delete template
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/templates/"+created.ID, nil)
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE /api/v1/templates/%s = %d", created.ID, rec.Code)
	}

	// 7. Verify deleted returns 404
	req = httptest.NewRequest(http.MethodGet, "/api/v1/templates/"+created.ID, nil)
	req.Header.Set("X-API-Key", "secret-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET deleted template = %d, want 404", rec.Code)
	}
}
