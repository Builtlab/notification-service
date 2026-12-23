package httpapi

import (
	"net/http"
	"strconv"
	"strings"
	"time"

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
	meta := audit.RequestMetaFromContext(r.Context())
	if meta != nil && meta.IsRecorded() {
		// Already atomically persisted inside the PostgreSQL write transaction.
		return
	}
	if appID == "" {
		appID = strings.TrimSpace(r.Header.Get("X-App-ID"))
	}
	s.auditLog.Record(r.Context(), audit.Entry{
		RequestID:    RequestIDFromContext(r.Context()),
		TraceID:      TraceIDFromContext(r.Context()),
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
	if meta != nil {
		meta.MarkRecorded()
	}
}

// auditRequestMiddleware guarantees every /api/v1/* service request is audited
// (including reads, preview, 401 unauthorized, and malformed payloads) without duplicating
// entries already committed atomically inside a PostgreSQL transaction.
func (s *Server) auditRequestMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/v1/") {
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		meta := audit.RequestMetaFromContext(r.Context())
		if meta != nil && meta.IsRecorded() {
			return
		}

		action, resourceType, resourceID := classifyRequest(r)
		outcome := audit.OutcomeSuccess
		if rec.status >= 400 {
			outcome = audit.OutcomeFailure
		}

		reqID, traceID, appID, keyHash, ip := meta.Snapshot()
		if reqID == "" {
			reqID = RequestIDFromContext(r.Context())
		}
		if traceID == "" {
			traceID = TraceIDFromContext(r.Context())
		}
		if keyHash == "" {
			keyHash = ActorKeyHashFromContext(r.Context())
		}

		s.auditLog.Record(r.Context(), audit.Entry{
			RequestID:    reqID,
			TraceID:      traceID,
			ActorAppID:   appID,
			ActorKeyHash: keyHash,
			ActorIP:      ip,
			Action:       action,
			ResourceType: resourceType,
			ResourceID:   resourceID,
			Outcome:      outcome,
			StatusCode:   rec.status,
			Details: map[string]any{
				"method":      r.Method,
				"path":        r.URL.Path,
				"duration_ms": time.Since(start).Milliseconds(),
			},
		})
		if meta != nil {
			meta.MarkRecorded()
		}
	})
}

func classifyRequest(r *http.Request) (action, resourceType, resourceID string) {
	p := r.URL.Path
	m := r.Method

	switch {
	case m == http.MethodPost && p == "/api/v1/notifications/send":
		return audit.ActionNotificationSend, audit.ResourceNotification, ""
	case m == http.MethodPost && p == "/api/v1/notifications/batch":
		return audit.ActionNotificationBatchSend, audit.ResourceNotification, ""
	case m == http.MethodGet && p == "/api/v1/notifications":
		return audit.ActionNotificationList, audit.ResourceNotification, ""
	case m == http.MethodGet && strings.HasPrefix(p, "/api/v1/notifications/"):
		return audit.ActionNotificationGet, audit.ResourceNotification, strings.TrimPrefix(p, "/api/v1/notifications/")
	case m == http.MethodPost && p == "/api/v1/templates/preview":
		return audit.ActionTemplatePreview, audit.ResourceTemplate, ""
	case m == http.MethodPost && p == "/api/v1/templates":
		return audit.ActionTemplateUpsert, audit.ResourceTemplate, ""
	case m == http.MethodGet && p == "/api/v1/templates":
		return audit.ActionTemplateList, audit.ResourceTemplate, ""
	case m == http.MethodGet && strings.HasPrefix(p, "/api/v1/templates/"):
		return audit.ActionTemplateGet, audit.ResourceTemplate, strings.TrimPrefix(p, "/api/v1/templates/")
	case m == http.MethodPut && strings.HasPrefix(p, "/api/v1/templates/"):
		return audit.ActionTemplateUpdate, audit.ResourceTemplate, strings.TrimPrefix(p, "/api/v1/templates/")
	case m == http.MethodDelete && strings.HasPrefix(p, "/api/v1/templates/"):
		return audit.ActionTemplateDelete, audit.ResourceTemplate, strings.TrimPrefix(p, "/api/v1/templates/")
	case m == http.MethodGet && p == "/api/v1/channels":
		return audit.ActionChannelList, audit.ResourceChannel, ""
	case m == http.MethodGet && p == "/api/v1/audit-logs":
		return audit.ActionAuditList, audit.ResourceAuditLog, ""
	default:
		return audit.ActionAPIRequest, audit.ResourceAPI, ""
	}
}

func (s *Server) handleListAuditLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))

	entries, err := s.auditLog.List(r.Context(), audit.Filter{
		TraceID:      strings.TrimSpace(q.Get("trace_id")),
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
