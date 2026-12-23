package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/template"
)

const maxTemplateBodyBytes = 2 << 20 // 2 MiB for HTML/text template uploads

type templateUpsertJSON struct {
	AppID          string         `json:"app_id"`
	Channel        domain.Channel `json:"channel"`
	Name           string         `json:"name"`
	Locale         string         `json:"locale"`
	Description    string         `json:"description"`
	Subject        string         `json:"subject"`
	BodyHTML       string         `json:"body_html"`
	BodyHTMLBase64 string         `json:"body_html_base64"`
	BodyText       string         `json:"body_text"`
	BodyTextBase64 string         `json:"body_text_base64"`
}

type previewRequest struct {
	AppID    string         `json:"app_id"`
	Channel  domain.Channel `json:"channel"`
	Template string         `json:"template"`
	Locale   string         `json:"locale"`
	Subject  string         `json:"subject"`
	BodyHTML string         `json:"body_html"`
	BodyText string         `json:"body_text"`
	Data     map[string]any `json:"data"`
}

func (s *Server) handleListTemplates(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	appID := strings.TrimSpace(q.Get("app_id"))
	ch := domain.Channel(strings.TrimSpace(q.Get("channel")))

	items, err := s.dispatcher.ListTemplates(r.Context(), appID, ch)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "LIST_TEMPLATES_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":     len(items),
		"templates": items,
	})
}

func (s *Server) handleCreateOrUpsertTemplate(w http.ResponseWriter, r *http.Request) {
	t, err := parseTemplatePayload(r)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_TEMPLATE_PAYLOAD", err.Error())
		return
	}
	if boundApp := AuthenticatedAppIDFromContext(r.Context()); boundApp != "" {
		t.AppID = boundApp
	} else if t.AppID == "" {
		t.AppID = strings.TrimSpace(r.Header.Get("X-App-ID"))
	}

	saved, err := s.dispatcher.UpsertTemplate(r.Context(), t)
	if err != nil {
		status, code := mapDomainError(err)
		s.recordAudit(r, t.AppID, audit.ActionTemplateUpsert, audit.ResourceTemplate, "", audit.OutcomeFailure, status, err.Error(), map[string]any{
			"channel": t.Channel,
			"name":    t.Name,
			"locale":  t.Locale,
		})
		writeError(w, r, status, code, err.Error())
		return
	}

	httpStatus := http.StatusCreated
	if saved.Version > 1 {
		httpStatus = http.StatusOK
	}
	s.recordAudit(r, saved.AppID, audit.ActionTemplateUpsert, audit.ResourceTemplate, saved.ID, audit.OutcomeSuccess, httpStatus, "", map[string]any{
		"channel": saved.Channel,
		"name":    saved.Name,
		"locale":  saved.Locale,
		"version": saved.Version,
	})
	writeJSON(w, httpStatus, saved)
}

func (s *Server) handleGetTemplate(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "template id is required")
		return
	}

	t, err := s.dispatcher.GetTemplate(r.Context(), id)
	if err != nil {
		status, code := mapDomainError(err)
		writeError(w, r, status, code, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleUpdateTemplate(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "template id is required")
		return
	}

	t, err := parseTemplatePayload(r)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_TEMPLATE_PAYLOAD", err.Error())
		return
	}
	t.ID = id

	updated, err := s.dispatcher.UpdateTemplate(r.Context(), t)
	if err != nil {
		status, code := mapDomainError(err)
		s.recordAudit(r, t.AppID, audit.ActionTemplateUpdate, audit.ResourceTemplate, id, audit.OutcomeFailure, status, err.Error(), nil)
		writeError(w, r, status, code, err.Error())
		return
	}
	s.recordAudit(r, updated.AppID, audit.ActionTemplateUpdate, audit.ResourceTemplate, updated.ID, audit.OutcomeSuccess, http.StatusOK, "", map[string]any{
		"channel": updated.Channel,
		"name":    updated.Name,
		"locale":  updated.Locale,
		"version": updated.Version,
	})
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteTemplate(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "template id is required")
		return
	}

	if err := s.dispatcher.DeleteTemplate(r.Context(), id); err != nil {
		status, code := mapDomainError(err)
		s.recordAudit(r, "", audit.ActionTemplateDelete, audit.ResourceTemplate, id, audit.OutcomeFailure, status, err.Error(), nil)
		writeError(w, r, status, code, err.Error())
		return
	}
	s.recordAudit(r, "", audit.ActionTemplateDelete, audit.ResourceTemplate, id, audit.OutcomeSuccess, http.StatusNoContent, "", nil)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePreviewTemplate(w http.ResponseWriter, r *http.Request) {
	var req previewRequest
	body := io.LimitReader(r.Body, maxTemplateBodyBytes)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	// Support inline draft preview when subject/body_html/body_text is provided without a template name.
	if strings.TrimSpace(req.Template) == "" {
		if strings.TrimSpace(req.Subject) == "" && strings.TrimSpace(req.BodyHTML) == "" && strings.TrimSpace(req.BodyText) == "" {
			writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "either template name or inline subject/body_html/body_text is required")
			return
		}
		rendered, err := s.dispatcher.PreviewTemplateDraft(req.Subject, req.BodyHTML, req.BodyText, req.Data)
		if err != nil {
			status, code := mapDomainError(err)
			writeError(w, r, status, code, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, rendered)
		return
	}

	if req.Channel == "" {
		req.Channel = domain.ChannelEmail
	}
	if req.AppID == "" {
		req.AppID = strings.TrimSpace(r.Header.Get("X-App-ID"))
	}

	rendered, err := s.dispatcher.PreviewTemplate(r.Context(), req.AppID, req.Channel, req.Template, req.Locale, req.Data)
	if err != nil {
		status, code := mapDomainError(err)
		writeError(w, r, status, code, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rendered)
}

// parseTemplatePayload accepts both multipart/form-data (for direct HTML/text file uploads)
// and application/json (with optional base64-encoded HTML/text fields).
func parseTemplatePayload(r *http.Request) (template.StoredTemplate, error) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if strings.HasPrefix(ct, "multipart/form-data") {
		return parseMultipartTemplate(r)
	}
	return parseJSONTemplate(r)
}

func parseMultipartTemplate(r *http.Request) (template.StoredTemplate, error) {
	r.Body = http.MaxBytesReader(nil, r.Body, maxTemplateBodyBytes)
	if err := r.ParseMultipartForm(maxTemplateBodyBytes); err != nil {
		return template.StoredTemplate{}, fmt.Errorf("parse multipart form: %w", err)
	}

	bodyHTML, err := readMultipartFieldOrFile(r, "body_html")
	if err != nil {
		return template.StoredTemplate{}, err
	}
	bodyText, err := readMultipartFieldOrFile(r, "body_text")
	if err != nil {
		return template.StoredTemplate{}, err
	}
	subject, err := readMultipartFieldOrFile(r, "subject")
	if err != nil {
		return template.StoredTemplate{}, err
	}

	return template.StoredTemplate{
		AppID:       strings.TrimSpace(r.FormValue("app_id")),
		Channel:     domain.Channel(strings.TrimSpace(r.FormValue("channel"))),
		Name:        strings.TrimSpace(r.FormValue("name")),
		Locale:      strings.TrimSpace(r.FormValue("locale")),
		Description: strings.TrimSpace(r.FormValue("description")),
		Subject:     subject,
		BodyHTML:    bodyHTML,
		BodyText:    bodyText,
	}, nil
}

func readMultipartFieldOrFile(r *http.Request, field string) (string, error) {
	file, _, err := r.FormFile(field)
	if err == nil {
		defer file.Close()
		b, readErr := io.ReadAll(io.LimitReader(file, maxTemplateBodyBytes))
		if readErr != nil {
			return "", fmt.Errorf("read uploaded file %q: %w", field, readErr)
		}
		return string(b), nil
	}
	return r.FormValue(field), nil
}

func parseJSONTemplate(r *http.Request) (template.StoredTemplate, error) {
	body := io.LimitReader(r.Body, maxTemplateBodyBytes)
	var req templateUpsertJSON
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return template.StoredTemplate{}, err
	}

	bodyHTML := req.BodyHTML
	if bodyHTML == "" && req.BodyHTMLBase64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(req.BodyHTMLBase64)
		if err != nil {
			return template.StoredTemplate{}, fmt.Errorf("decode body_html_base64: %w", err)
		}
		bodyHTML = string(decoded)
	}

	bodyText := req.BodyText
	if bodyText == "" && req.BodyTextBase64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(req.BodyTextBase64)
		if err != nil {
			return template.StoredTemplate{}, fmt.Errorf("decode body_text_base64: %w", err)
		}
		bodyText = string(decoded)
	}

	return template.StoredTemplate{
		AppID:       req.AppID,
		Channel:     req.Channel,
		Name:        req.Name,
		Locale:      req.Locale,
		Description: req.Description,
		Subject:     req.Subject,
		BodyHTML:    bodyHTML,
		BodyText:    bodyText,
	}, nil
}
