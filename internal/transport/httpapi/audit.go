package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/QuDaMyker/notification-service/internal/audit"
)

func (s *Server) recordAudit(
	r *http.Request,
	appID, action, resourceType, resourceID, outcome string,
	statusCode int,
	errMsg string,
	details map[string]any,
) {
	if s.auditLog == nil {
		return
	}
	if appID == "" {
		appID = strings.TrimSpace(r.Header.Get("X-App-ID"))
	}
	s.auditLog.Record(r.Context(), audit.Entry{
		RequestID:    RequestIDFromContext(r.Context()),
		ActorAppID:   appID,
		ActorKeyHash: ActorKeyHashFromContext(r.Context()),
		ActorIP:      clientIP(r),
		Action:       action,
		ResourceType: resourceType,
		ResourceID:   resourceID,
		Outcome:      outcome,
		StatusCode:   statusCode,
		Error:        errMsg,
		Details:      details,
	})
}

func (s *Server) handleListAuditLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))

	entries, err := s.auditLog.List(r.Context(), audit.Filter{
		Action:       strings.TrimSpace(q.Get("action")),
		ActorAppID:   strings.TrimSpace(q.Get("actor_app_id")),
		ResourceType: strings.TrimSpace(q.Get("resource_type")),
		ResourceID:   strings.TrimSpace(q.Get("resource_id")),
		Outcome:      strings.TrimSpace(q.Get("outcome")),
		Limit:        limit,
		Offset:       offset,
	})
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "LIST_AUDIT_LOGS_FAILED", err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"count":      len(entries),
		"audit_logs": entries,
	})
}
