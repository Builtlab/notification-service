package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/configstore"
	"github.com/QuDaMyker/notification-service/internal/service"
)

const svixTimestampTolerance = 5 * time.Minute

// WithResendWebhookSecret configures the fallback Svix signing secret (whsec_...)
// used to verify POST /webhooks/resend requests when not overridden in configuration_data.
func WithResendWebhookSecret(secret string) ServerOption {
	return func(o *serverOptions) {
		o.resendWebhookSecret = strings.TrimSpace(secret)
	}
}

// WithCooldownStore attaches a shared provider circuit-breaker store so webhooks and
// admin APIs can inspect, trip, or clear active provider cooldowns.
func WithCooldownStore(store channel.CooldownStore) ServerOption {
	return func(o *serverOptions) {
		o.cooldownStore = store
	}
}

type resendWebhookPayload struct {
	Type      string `json:"type"`
	CreatedAt string `json:"created_at"`
	Data      struct {
		EmailID   string   `json:"email_id"`
		From      string   `json:"from"`
		To        []string `json:"to"`
		Subject   string   `json:"subject"`
		MessageID string   `json:"message_id"`
		Bounce    *struct {
			Message string `json:"message"`
			SubType string `json:"subType"`
			Type    string `json:"type"`
		} `json:"bounce"`
		Failed *struct {
			Reason string `json:"reason"`
		} `json:"failed"`
	} `json:"data"`
}

func (s *Server) resolveResendWebhookSecret(ctx context.Context) string {
	if s.configStore != nil {
		if items, err := s.configStore.ListItems(ctx, configstore.CategoryEmailProviders); err == nil {
			for _, it := range items {
				prov := strings.ToLower(strings.TrimSpace(stringFromMap(it.Value, "provider")))
				if strings.EqualFold(it.Key, "resend") || prov == "resend" {
					if sec := strings.TrimSpace(stringFromMap(it.Value, "webhook_secret")); sec != "" {
						return sec
					}
				}
			}
		}
	}
	return s.resendWebhookSecret
}

func stringFromMap(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

// verifySvixSignature verifies Standard Webhooks / Svix HMAC-SHA256 webhook signatures
// sent by Resend (svix-id, svix-timestamp, svix-signature).
func verifySvixSignature(rawBody []byte, headers http.Header, secret string, now time.Time) error {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return errors.New("webhook signing secret is not configured")
	}
	svixID := firstHeader(headers, "svix-id", "webhook-id")
	svixTS := firstHeader(headers, "svix-timestamp", "webhook-timestamp")
	svixSig := firstHeader(headers, "svix-signature", "webhook-signature")
	if svixID == "" || svixTS == "" || svixSig == "" {
		return errors.New("missing required svix signature headers")
	}

	tsSec, err := strconv.ParseInt(svixTS, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid svix-timestamp: %w", err)
	}
	skew := math.Abs(now.UTC().Sub(time.Unix(tsSec, 0).UTC()).Seconds())
	if skew > svixTimestampTolerance.Seconds() {
		return fmt.Errorf("svix-timestamp outside %.0fs tolerance window", svixTimestampTolerance.Seconds())
	}

	keyB64 := strings.TrimPrefix(secret, "whsec_")
	keyBytes, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil {
		keyBytes, err = base64.RawStdEncoding.DecodeString(keyB64)
		if err != nil {
			return fmt.Errorf("invalid base64 webhook secret: %w", err)
		}
	}

	mac := hmac.New(sha256.New, keyBytes)
	mac.Write([]byte(svixID))
	mac.Write([]byte("."))
	mac.Write([]byte(svixTS))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	expected := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	for _, token := range strings.Fields(svixSig) {
		version, sig, ok := strings.Cut(token, ",")
		if !ok || version != "v1" || sig == "" {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(sig), []byte(expected)) == 1 {
			return nil
		}
	}
	return errors.New("svix signature mismatch")
}

func firstHeader(h http.Header, names ...string) string {
	for _, n := range names {
		if v := strings.TrimSpace(h.Get(n)); v != "" {
			return v
		}
	}
	return ""
}

func (s *Server) handleResendWebhook(w http.ResponseWriter, r *http.Request) {
	secret := s.resolveResendWebhookSecret(r.Context())
	if secret == "" {
		writeError(w, r, http.StatusServiceUnavailable, "WEBHOOK_SECRET_NOT_CONFIGURED", "Resend webhook_secret (whsec_...) is not configured")
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "READ_BODY_FAILED", err.Error())
		return
	}

	now := time.Now().UTC()
	if err := verifySvixSignature(rawBody, r.Header, secret, now); err != nil {
		s.log.Warn("rejected resend webhook with invalid signature", "error", err, "ip", clientIP(r))
		s.recordAudit(r, "resend", "notification.webhook", audit.ResourceNotification, "", audit.OutcomeFailure, http.StatusUnauthorized, err.Error(), map[string]any{
			"provider": "resend_api",
		})
		writeError(w, r, http.StatusUnauthorized, "INVALID_WEBHOOK_SIGNATURE", err.Error())
		return
	}

	var payload resendWebhookPayload
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	eventType := strings.ToLower(strings.TrimSpace(payload.Type))
	emailID := strings.TrimSpace(payload.Data.EmailID)
	occurredAt := now
	if payload.CreatedAt != "" {
		if parsed, parseErr := time.Parse(time.RFC3339Nano, payload.CreatedAt); parseErr == nil {
			occurredAt = parsed.UTC()
		}
	}

	var reason string
	switch eventType {
	case "email.bounced":
		if payload.Data.Bounce != nil {
			parts := make([]string, 0, 2)
			if payload.Data.Bounce.Type != "" || payload.Data.Bounce.SubType != "" {
				parts = append(parts, strings.Trim(payload.Data.Bounce.Type+"/"+payload.Data.Bounce.SubType, "/"))
			}
			if payload.Data.Bounce.Message != "" {
				parts = append(parts, payload.Data.Bounce.Message)
			}
			reason = "resend bounced: " + strings.Join(parts, " - ")
		} else {
			reason = "resend reported email.bounced"
		}
	case "email.failed":
		if payload.Data.Failed != nil && strings.TrimSpace(payload.Data.Failed.Reason) != "" {
			reason = "resend failed: " + strings.TrimSpace(payload.Data.Failed.Reason)
		} else {
			reason = "resend async delivery failed (webhook email.failed)"
		}
		// If Resend failed asynchronously due to quota or before SES handoff (empty message_id),
		// trip the shared circuit breaker so subsequent sends immediately fail over.
		if s.cooldownStore != nil {
			reasonLower := strings.ToLower(reason)
			var targetUntil time.Time
			var cdReason string
			if strings.Contains(reasonLower, "quota") || strings.Contains(reasonLower, "limit") {
				targetUntil = channel.NextUTCMidnight(now)
				cdReason = "webhook_email_failed_quota"
			} else if strings.TrimSpace(payload.Data.MessageID) == "" {
				targetUntil = now.Add(30 * time.Minute)
				cdReason = "webhook_email_failed_no_handoff"
			}
			if !targetUntil.IsZero() {
				existing, active := s.cooldownStore.GetCooldown(r.Context(), "resend_api")
				if !active || targetUntil.After(existing.Until) {
					_ = s.cooldownStore.SetCooldown(r.Context(), "resend_api", targetUntil, cdReason)
					s.log.Warn("tripped resend_api cooldown from webhook email.failed",
						"email_id", emailID,
						"reason", cdReason,
						"until", targetUntil.UTC().Format(time.RFC3339),
					)
				}
			}
		}
	}

	res, err := s.dispatcher.HandleProviderWebhook(r.Context(), service.WebhookDeliveryEvent{
		Provider:          "resend_api",
		ProviderMessageID: emailID,
		EventType:         eventType,
		Reason:            reason,
		OccurredAt:        occurredAt,
	})
	if err != nil {
		s.log.Error("failed processing resend webhook", "email_id", emailID, "event_type", eventType, "error", err)
		writeError(w, r, http.StatusInternalServerError, "WEBHOOK_PROCESS_FAILED", err.Error())
		return
	}

	action := "notification.webhook"
	if res.FallbackTriggered {
		action = "notification.webhook_fallback"
	}
	outcome := audit.OutcomeSuccess
	if eventType == "email.bounced" || (eventType == "email.failed" && !res.FallbackTriggered) {
		outcome = audit.OutcomeFailure
	}
	s.recordAudit(r, res.AppID, action, audit.ResourceNotification, res.NotificationID, outcome, http.StatusOK, reason, map[string]any{
		"provider":            "resend_api",
		"provider_message_id": emailID,
		"event_type":          eventType,
		"action":              res.Action,
		"status":              res.Status,
		"fallback_triggered":  res.FallbackTriggered,
	})

	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleClearProviderCooldown(w http.ResponseWriter, r *http.Request) {
	provider := strings.TrimSpace(r.PathValue("provider"))
	if provider == "" {
		writeError(w, r, http.StatusBadRequest, "INVALID_INPUT", "provider name is required")
		return
	}
	if s.cooldownStore != nil {
		if err := s.cooldownStore.ClearCooldown(r.Context(), provider); err != nil {
			writeError(w, r, http.StatusInternalServerError, "CLEAR_COOLDOWN_FAILED", err.Error())
			return
		}
	}
	s.recordAudit(r, "", "provider.cooldown_clear", "provider", provider, audit.OutcomeSuccess, http.StatusOK, "", map[string]any{
		"provider": provider,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"status":             "cleared",
		"provider":           provider,
		"provider_cooldowns": s.listProviderCooldowns(r.Context()),
	})
}

func (s *Server) listProviderCooldowns(ctx context.Context) []channel.ProviderCooldown {
	if s.cooldownStore == nil {
		return []channel.ProviderCooldown{}
	}
	items := s.cooldownStore.ListCooldowns(ctx)
	if items == nil {
		return []channel.ProviderCooldown{}
	}
	return items
}
