package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/apikey"
	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/configstore"
	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/service"
)

const (
	maxBodyBytes  = 1 << 20 // 1 MiB
	maxBatchItems = 100
)

// Server exposes the HTTP REST API for notification-service.
type Server struct {
	dispatcher          *service.Dispatcher
	auditLog            *audit.Logger
	keyManager          *apikey.Manager
	configStore         configstore.Store
	configReload        ConfigReloadFunc
	resendWebhookSecret string
	cooldownStore       channel.CooldownStore
	log                 *slog.Logger
	handler             http.Handler
}

// NewServer creates an HTTP handler with routes and middleware configured.
func NewServer(dispatcher *service.Dispatcher, auditLog *audit.Logger, apiKeys []string, log *slog.Logger, opts ...ServerOption) *Server {
	if log == nil {
		log = slog.Default()
	}
	if auditLog == nil {
		auditLog = audit.NewLogger(nil, log)
	}
	var cfg serverOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	s := &Server{
		dispatcher:          dispatcher,
		auditLog:            auditLog,
		keyManager:          cfg.keyManager,
		configStore:         cfg.configStore,
		configReload:        cfg.configReload,
		resendWebhookSecret: cfg.resendWebhookSecret,
		cooldownStore:       cfg.cooldownStore,
		log:                 log,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	mux.HandleFunc("POST /webhooks/resend", s.handleResendWebhook)
	mux.HandleFunc("POST /api/v1/notifications/send", s.handleSend)
	mux.HandleFunc("POST /api/v1/notifications/batch", s.handleSendBatch)
	mux.HandleFunc("POST /api/v1/notifications/retry-failed", s.handleRetryFailed)
	mux.HandleFunc("GET /api/v1/notifications", s.handleListNotifications)
	mux.HandleFunc("GET /api/v1/notifications/{id}", s.handleGetStatus)
	mux.HandleFunc("POST /api/v1/notifications/{id}/retry", s.handleRetryNotification)
	mux.HandleFunc("GET /api/v1/notifications/{id}/attempts", s.handleListAttempts)
	mux.HandleFunc("GET /api/v1/templates", s.handleListTemplates)
	mux.HandleFunc("POST /api/v1/templates", s.handleCreateOrUpsertTemplate)
	mux.HandleFunc("GET /api/v1/templates/{id}", s.handleGetTemplate)
	mux.HandleFunc("PUT /api/v1/templates/{id}", s.handleUpdateTemplate)
	mux.HandleFunc("DELETE /api/v1/templates/{id}", s.handleDeleteTemplate)
	mux.HandleFunc("POST /api/v1/templates/preview", s.handlePreviewTemplate)
	mux.HandleFunc("GET /api/v1/channels", s.handleListChannels)
	mux.HandleFunc("GET /api/v1/audit-logs", s.handleListAuditLogs)
	mux.HandleFunc("GET /api/v1/admin/metrics", s.handleGetMetrics)
	mux.HandleFunc("GET /api/v1/admin/batches", s.handleListBatches)
	mux.HandleFunc("POST /api/v1/admin/api-keys", s.handleCreateAPIKey)
	mux.HandleFunc("GET /api/v1/admin/api-keys", s.handleListAPIKeys)
	mux.HandleFunc("GET /api/v1/admin/api-keys/{id}", s.handleGetAPIKey)
	mux.HandleFunc("PUT /api/v1/admin/api-keys/{id}", s.handleUpdateAPIKey)
	mux.HandleFunc("POST /api/v1/admin/api-keys/{id}/rotate", s.handleRotateAPIKey)
	mux.HandleFunc("DELETE /api/v1/admin/api-keys/{id}", s.handleRevokeAPIKey)
	mux.HandleFunc("GET /api/v1/admin/config-categories", s.handleListConfigCategories)
	mux.HandleFunc("POST /api/v1/admin/config-categories", s.handleUpsertConfigCategory)
	mux.HandleFunc("GET /api/v1/admin/configurations", s.handleListConfigurations)
	mux.HandleFunc("POST /api/v1/admin/configurations", s.handleUpsertConfiguration)
	mux.HandleFunc("PUT /api/v1/admin/configurations/{id}", s.handleUpdateConfiguration)
	mux.HandleFunc("DELETE /api/v1/admin/configurations/{id}", s.handleDeleteConfiguration)
	mux.HandleFunc("POST /api/v1/admin/configurations/reload", s.handleReloadConfigurations)
	mux.HandleFunc("DELETE /api/v1/admin/providers/{provider}/cooldown", s.handleClearProviderCooldown)

	// Compose middleware chain: requestID -> recover -> logging -> audit -> auth -> rateLimit -> mux.
	// Running auth before rateLimit binds per-service DB quotas to the authenticated app_id.
	var h http.Handler = mux
	h = rateLimitMiddleware(cfg.rateLimiter)(h)
	h = apiKeyAuthMiddleware(apiKeys, cfg.adminKeys, cfg.keyManager)(h)
	h = s.auditRequestMiddleware(h)
	h = loggingMiddleware(log)(h)
	h = recoverMiddleware(log)(h)
	h = requestIDMiddleware(h)
	s.handler = h

	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if err := s.dispatcher.PingStore(r.Context()); err != nil {
		writeError(w, r, http.StatusServiceUnavailable, "STORE_UNAVAILABLE", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":   "ready",
		"channels": s.dispatcher.Channels(),
	})
}

func (s *Server) handleSend(w http.ResponseWriter, r *http.Request) {
	var n domain.Notification
	if err := decodeJSON(r, &n); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	if n.IdempotencyKey == "" {
		n.IdempotencyKey = strings.TrimSpace(r.Header.Get("X-Idempotency-Key"))
	}
	if boundApp := AuthenticatedAppIDFromContext(r.Context()); boundApp != "" {
		n.AppID = boundApp
	} else if n.AppID == "" {
		n.AppID = strings.TrimSpace(r.Header.Get("X-App-ID"))
	}
	if n.TraceID == "" {
		n.TraceID = TraceIDFromContext(r.Context())
	}
	if meta := audit.RequestMetaFromContext(r.Context()); meta != nil {
		meta.SetActorAppID(n.AppID)
	}

	if svcKey, ok := AuthenticatedServiceKeyFromContext(r.Context()); ok {
		from, fromName, err := svcKey.ResolveSender(n.From, n.FromName)
		if err != nil {
			writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", err.Error())
			return
		}
		n.From = from
		n.FromName = fromName
	}

	res, err := s.dispatcher.Send(r.Context(), n)
	details := map[string]any{
		"channel":           n.Channel,
		"template":          n.Template,
		"async":             n.Async,
		"from":              n.From,
		"from_name":         n.FromName,
		"recipient":         recipientTarget(n.Recipient),
		"idempotency_key":   n.IdempotencyKey,
		"provider":          res.Provider,
		"status":            res.Status,
		"attempts":          res.Attempts,
		"idempotent_replay": res.IdempotentReplay,
	}
	if res.ProviderMessageID != "" {
		details["provider_message_id"] = res.ProviderMessageID
	}

	if err != nil {
		status, code := mapDomainError(err)
		s.recordAudit(r, n.AppID, audit.ActionNotificationSend, audit.ResourceNotification, res.NotificationID, audit.OutcomeFailure, status, err.Error(), details)
		writeError(w, r, status, code, err.Error())
		return
	}

	httpStatus := http.StatusOK
	if res.Status == domain.StatusQueued {
		httpStatus = http.StatusAccepted
	}
	outcome := audit.OutcomeSuccess
	errMsg := ""
	if res.Status == domain.StatusFailed {
		outcome = audit.OutcomeFailure
		errMsg = res.Error
	}
	s.recordAudit(r, n.AppID, audit.ActionNotificationSend, audit.ResourceNotification, res.NotificationID, outcome, httpStatus, errMsg, details)
	writeJSON(w, httpStatus, res)
}

func recipientTarget(r domain.Recipient) string {
	if r.Email != "" {
		return r.Email
	}
	if r.Phone != "" {
		return r.Phone
	}
	if r.DeviceToken != "" {
		return r.DeviceToken
	}
	return ""
}

type batchRequest struct {
	Notifications []domain.Notification `json:"notifications"`
}

func (s *Server) handleSendBatch(w http.ResponseWriter, r *http.Request) {
	var req batchRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	if len(req.Notifications) == 0 {
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "notifications array must not be empty")
		return
	}
	if len(req.Notifications) > maxBatchItems {
		writeError(w, r, http.StatusBadRequest, "BATCH_TOO_LARGE", "maximum 100 notifications per batch")
		return
	}

	boundApp := AuthenticatedAppIDFromContext(r.Context())
	appID := strings.TrimSpace(r.Header.Get("X-App-ID"))
	if boundApp != "" {
		appID = boundApp
	}
	traceID := TraceIDFromContext(r.Context())
	svcKey, hasSvcKey := AuthenticatedServiceKeyFromContext(r.Context())
	for i := range req.Notifications {
		if boundApp != "" {
			req.Notifications[i].AppID = boundApp
		} else if req.Notifications[i].AppID == "" {
			req.Notifications[i].AppID = appID
		}
		if req.Notifications[i].TraceID == "" {
			req.Notifications[i].TraceID = traceID
		}
		if hasSvcKey {
			from, fromName, err := svcKey.ResolveSender(req.Notifications[i].From, req.Notifications[i].FromName)
			if err != nil {
				writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", err.Error())
				return
			}
			req.Notifications[i].From = from
			req.Notifications[i].FromName = fromName
		}
	}

	results := s.dispatcher.SendBatch(r.Context(), req.Notifications)
	failed := 0
	for _, item := range results {
		if item.Error != "" {
			failed++
		}
	}
	s.recordAudit(r, appID, audit.ActionNotificationBatchSend, audit.ResourceNotification, "", audit.OutcomeSuccess, http.StatusOK, "", map[string]any{
		"count":  len(results),
		"failed": failed,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"count":   len(results),
		"results": results,
	})
}

func (s *Server) handleListNotifications(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))

	items, err := s.dispatcher.ListNotifications(r.Context(), service.ListFilter{
		TraceID:  strings.TrimSpace(q.Get("trace_id")),
		AppID:    strings.TrimSpace(q.Get("app_id")),
		Channel:  domain.Channel(strings.TrimSpace(q.Get("channel"))),
		Status:   domain.Status(strings.TrimSpace(q.Get("status"))),
		Provider: strings.TrimSpace(q.Get("provider")),
		Limit:    limit,
		Offset:   offset,
	})
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "LIST_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":         len(items),
		"notifications": items,
	})
}

func (s *Server) handleGetStatus(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "notification id is required")
		return
	}

	res, err := s.dispatcher.GetStatus(r.Context(), id)
	if err != nil {
		status, code := mapDomainError(err)
		writeError(w, r, status, code, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListAttempts(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "notification id is required")
		return
	}
	attempts, err := s.dispatcher.ListAttempts(r.Context(), id)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "LIST_ATTEMPTS_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":    len(attempts),
		"attempts": attempts,
	})
}

func (s *Server) handleRetryNotification(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "notification id is required")
		return
	}

	res, err := s.dispatcher.Retry(r.Context(), id)
	if err != nil {
		status, code := mapDomainError(err)
		s.recordAudit(r, "", audit.ActionNotificationRetry, audit.ResourceNotification, id, audit.OutcomeFailure, status, err.Error(), nil)
		writeError(w, r, status, code, err.Error())
		return
	}

	httpStatus := http.StatusOK
	if res.Status == domain.StatusQueued {
		httpStatus = http.StatusAccepted
	}
	s.recordAudit(r, "", audit.ActionNotificationRetry, audit.ResourceNotification, id, audit.OutcomeSuccess, httpStatus, "", map[string]any{
		"status": res.Status,
	})
	writeJSON(w, httpStatus, res)
}

type retryFailedRequest struct {
	IDs     []string `json:"ids"`
	TraceID string   `json:"trace_id"`
	AppID   string   `json:"app_id"`
	Limit   int      `json:"limit"`
}

func (s *Server) handleRetryFailed(w http.ResponseWriter, r *http.Request) {
	var req retryFailedRequest
	if r.Body != nil {
		if err := decodeJSON(r, &req); err != nil && !errors.Is(err, io.EOF) {
			writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
			return
		}
	}

	results, err := s.dispatcher.RetryFailed(r.Context(), req.IDs, req.TraceID, req.AppID, req.Limit)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "RETRY_FAILED", err.Error())
		return
	}

	failed := 0
	for _, item := range results {
		if item.Error != "" {
			failed++
		}
	}
	queued := len(results) - failed
	s.recordAudit(r, req.AppID, audit.ActionNotificationRetry, audit.ResourceNotification, "", audit.OutcomeSuccess, http.StatusOK, "", map[string]any{
		"count":    len(results),
		"queued":   queued,
		"failed":   failed,
		"trace_id": req.TraceID,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"count":   len(results),
		"queued":  queued,
		"failed":  failed,
		"results": results,
	})
}

func (s *Server) handleListBatches(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))

	batches, err := s.dispatcher.ListBatches(r.Context(), service.BatchFilter{
		AppID:    strings.TrimSpace(q.Get("app_id")),
		Template: strings.TrimSpace(q.Get("template")),
		Limit:    limit,
		Offset:   offset,
	})
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "LIST_BATCHES_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":   len(batches),
		"batches": batches,
	})
}

func (s *Server) handleGetMetrics(w http.ResponseWriter, r *http.Request) {
	windowParam := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("window")))
	var (
		windowName string
		windowDur  time.Duration
	)
	switch windowParam {
	case "", "24h":
		windowName = "24h"
		windowDur = 24 * time.Hour
	case "7d":
		windowName = "7d"
		windowDur = 7 * 24 * time.Hour
	case "30d":
		windowName = "30d"
		windowDur = 30 * 24 * time.Hour
	default:
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "window must be one of: 24h, 7d, 30d")
		return
	}

	report, err := s.dispatcher.GetMetrics(r.Context(), windowName, windowDur)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "METRICS_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleListChannels(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"channels": s.dispatcher.Channels(),
	})
}

func decodeJSON(r *http.Request, dst any) error {
	body := io.LimitReader(r.Body, maxBodyBytes)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func mapDomainError(err error) (int, string) {
	switch {
	case errors.Is(err, domain.ErrInvalidInput):
		return http.StatusBadRequest, "INVALID_INPUT"
	case errors.Is(err, domain.ErrUnsupportedChannel):
		return http.StatusBadRequest, "UNSUPPORTED_CHANNEL"
	case errors.Is(err, domain.ErrProviderNotConfigured):
		return http.StatusNotImplemented, "PROVIDER_NOT_CONFIGURED"
	case errors.Is(err, domain.ErrTemplateNotFound):
		return http.StatusNotFound, "TEMPLATE_NOT_FOUND"
	case errors.Is(err, domain.ErrTemplateRender):
		return http.StatusUnprocessableEntity, "TEMPLATE_RENDER_ERROR"
	case errors.Is(err, domain.ErrNotificationNotFound):
		return http.StatusNotFound, "NOTIFICATION_NOT_FOUND"
	case errors.Is(err, domain.ErrRetryNotAllowed):
		return http.StatusConflict, "RETRY_NOT_ALLOWED"
	case errors.Is(err, domain.ErrQueueFull):
		return http.StatusServiceUnavailable, "QUEUE_FULL"
	default:
		var de *domain.DeliveryError
		if errors.As(err, &de) {
			return http.StatusBadGateway, "DELIVERY_FAILED"
		}
		return http.StatusInternalServerError, "INTERNAL_ERROR"
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	writeJSON(w, status, map[string]string{
		"code":       code,
		"error":      msg,
		"request_id": RequestIDFromContext(r.Context()),
		"trace_id":   TraceIDFromContext(r.Context()),
	})
}
