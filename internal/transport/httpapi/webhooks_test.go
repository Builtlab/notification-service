package httpapi

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/service"
	"github.com/QuDaMyker/notification-service/internal/template"
)

type webhookStubSender struct {
	name string
	fn   func(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error)
}

func (s *webhookStubSender) Channel() domain.Channel { return domain.ChannelEmail }
func (s *webhookStubSender) Name() string            { return s.name }
func (s *webhookStubSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	return s.fn(ctx, msg)
}

func signSvix(t *testing.T, id string, ts int64, body []byte, secret string) string {
	t.Helper()
	rawKey, err := base64.StdEncoding.DecodeString(secret[len("whsec_"):])
	if err != nil {
		t.Fatalf("decode test secret: %v", err)
	}
	mac := hmac.New(sha256.New, rawKey)
	mac.Write([]byte(fmt.Sprintf("%s.%d.", id, ts)))
	mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func newWebhookTestServer(t *testing.T, resendCalls *int, mailrelayCalls *int, secret string) (*Server, *service.Dispatcher, *channel.MemoryCooldownStore) {
	t.Helper()
	store := service.NewMemoryStore(time.Hour)
	cdStore := channel.NewMemoryCooldownStore()
	eng, err := template.NewEngine("")
	if err != nil {
		t.Fatalf("template engine: %v", err)
	}

	p1 := &webhookStubSender{
		name: "resend_api",
		fn: func(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
			if resendCalls != nil {
				*resendCalls++
			}
			return domain.SendResult{
				NotificationID:    msg.NotificationID,
				Channel:           domain.ChannelEmail,
				Provider:          "resend_api",
				ProviderMessageID: "re_msg_" + msg.NotificationID,
				Status:            domain.StatusSent,
			}, nil
		},
	}
	p2 := &webhookStubSender{
		name: "mailrelay_api",
		fn: func(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
			if mailrelayCalls != nil {
				*mailrelayCalls++
			}
			return domain.SendResult{
				NotificationID:    msg.NotificationID,
				Channel:           domain.ChannelEmail,
				Provider:          "mailrelay_api",
				ProviderMessageID: "mr_msg_" + msg.NotificationID,
				Status:            domain.StatusSent,
			}, nil
		},
	}

	reg := channel.NewRegistry()
	reg.Register(channel.NewFallbackSenderWithOptions([]channel.Sender{p1, p2}, channel.FallbackOptions{
		LockDailyQuotaUntilMidnight: true,
		CooldownStore:               cdStore,
	}))

	disp := service.NewDispatcher(reg, eng, nil, store, service.RetryPolicy{MaxAttempts: 1}, nil)
	srv := NewServer(disp, nil, []string{"test-api-key"}, nil,
		WithResendWebhookSecret(secret),
		WithCooldownStore(cdStore),
	)
	return srv, disp, cdStore
}

func TestResendWebhook_DeliveredBouncedAndTransactionalFallback(t *testing.T) {
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("super-secret-resend-webhook-key"))
	resendCalls := 0
	mailrelayCalls := 0
	srv, disp, cdStore := newWebhookTestServer(t, &resendCalls, &mailrelayCalls, secret)

	// 1) Send a transactional OTP email (accepted by Resend initially).
	otpRes, err := disp.Send(context.Background(), domain.Notification{
		AppID:     "bff-edu-vn",
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "user@example.com"},
		Template:  "otp",
		Subject:   "Your OTP Code",
		BodyText:  "Code: 123456",
		Data:      map[string]any{"Code": "123456", "AppName": "BFF"},
	})
	if err != nil {
		t.Fatalf("send otp: %v", err)
	}
	if otpRes.Provider != "resend_api" || otpRes.Status != domain.StatusSent {
		t.Fatalf("unexpected initial otp result: %+v", otpRes)
	}

	// 2) Send a promotion email (bulk via metadata priority=bulk, should NOT auto-fallback on email.failed).
	promoRes, err := disp.Send(context.Background(), domain.Notification{
		AppID:     "nutrifit",
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "promo@example.com"},
		Subject:   "Big Sale",
		BodyText:  "50% off",
		Metadata:  map[string]string{"priority": "bulk"},
	})
	if err != nil {
		t.Fatalf("send promo: %v", err)
	}

	// 3) Send a welcome email that will receive email.delivered, and another that will bounce.
	welcomeRes, err := disp.Send(context.Background(), domain.Notification{
		AppID:     "nutrifit",
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "welcome@example.com"},
		Template:  "welcome",
		Subject:   "Welcome",
		BodyText:  "Hi!",
		Data:      map[string]any{"Name": "Alex", "AppName": "NutriFit", "ActionURL": "https://example.com"},
	})
	if err != nil {
		t.Fatalf("send welcome: %v", err)
	}
	bounceRes, err := disp.Send(context.Background(), domain.Notification{
		AppID:     "nutrifit",
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "bounce@example.com"},
		Template:  "welcome",
		Subject:   "Welcome",
		BodyText:  "Hi!",
		Data:      map[string]any{"Name": "Bob", "AppName": "NutriFit", "ActionURL": "https://example.com"},
	})
	if err != nil {
		t.Fatalf("send bounce test: %v", err)
	}

	postWebhook := func(payload map[string]any, sigOverride string) *httptest.ResponseRecorder {
		body, _ := json.Marshal(payload)
		ts := time.Now().UTC().Unix()
		svixID := "msg_" + strconv.FormatInt(ts, 10)
		req := httptest.NewRequest(http.MethodPost, "/webhooks/resend", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("svix-id", svixID)
		req.Header.Set("svix-timestamp", strconv.FormatInt(ts, 10))
		if sigOverride != "" {
			req.Header.Set("svix-signature", sigOverride)
		} else {
			req.Header.Set("svix-signature", signSvix(t, svixID, ts, body, secret))
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// Invalid signature must be rejected with 401 (even without X-API-Key).
	badRec := postWebhook(map[string]any{"type": "email.delivered", "data": map[string]any{"email_id": welcomeRes.ProviderMessageID}}, "v1,invalid==")
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("invalid signature status = %d, want 401; body=%s", badRec.Code, badRec.Body.String())
	}

	// Valid email.delivered updates status to delivered.
	delRec := postWebhook(map[string]any{
		"type":       "email.delivered",
		"created_at": time.Now().UTC().Format(time.RFC3339),
		"data":       map[string]any{"email_id": welcomeRes.ProviderMessageID, "message_id": "<ses-123@amazonses.com>"},
	}, "")
	if delRec.Code != http.StatusOK {
		t.Fatalf("delivered status = %d, body=%s", delRec.Code, delRec.Body.String())
	}
	gotWelcome, err := disp.GetStatus(context.Background(), welcomeRes.NotificationID)
	if err != nil || gotWelcome.Status != domain.StatusDelivered || gotWelcome.DeliveryEvent != "email.delivered" {
		t.Fatalf("welcome after delivered webhook = %+v, err=%v", gotWelcome, err)
	}

	// Valid email.bounced updates status to bounced with reason and does NOT fallback.
	bounceRec := postWebhook(map[string]any{
		"type":       "email.bounced",
		"created_at": time.Now().UTC().Format(time.RFC3339),
		"data": map[string]any{
			"email_id": bounceRes.ProviderMessageID,
			"bounce": map[string]any{
				"type":    "Permanent",
				"subType": "Suppressed",
				"message": "Mailbox does not exist",
			},
		},
	}, "")
	if bounceRec.Code != http.StatusOK {
		t.Fatalf("bounce status = %d, body=%s", bounceRec.Code, bounceRec.Body.String())
	}
	gotBounce, err := disp.GetStatus(context.Background(), bounceRes.NotificationID)
	if err != nil || gotBounce.Status != domain.StatusBounced || gotBounce.DeliveryEvent != "email.bounced" || gotBounce.Error == "" {
		t.Fatalf("bounce after webhook = %+v, err=%v", gotBounce, err)
	}
	if mailrelayCalls != 0 {
		t.Fatalf("mailrelayCalls = %d, want 0 (bounces must not auto-fallback)", mailrelayCalls)
	}

	// Valid email.failed on transactional OTP automatically falls back to mailrelay_api and trips cooldown.
	failOTPRec := postWebhook(map[string]any{
		"type":       "email.failed",
		"created_at": time.Now().UTC().Format(time.RFC3339),
		"data": map[string]any{
			"email_id": otpRes.ProviderMessageID,
			"failed":   map[string]any{"reason": "daily quota exceeded"},
		},
	}, "")
	if failOTPRec.Code != http.StatusOK {
		t.Fatalf("failed otp status = %d, body=%s", failOTPRec.Code, failOTPRec.Body.String())
	}
	var otpWebhookOut service.WebhookProcessResult
	if err := json.Unmarshal(failOTPRec.Body.Bytes(), &otpWebhookOut); err != nil {
		t.Fatalf("decode webhook result: %v", err)
	}
	if !otpWebhookOut.FallbackTriggered {
		t.Fatalf("expected FallbackTriggered=true for transactional otp, got %+v", otpWebhookOut)
	}
	if mailrelayCalls != 1 {
		t.Fatalf("mailrelayCalls = %d, want 1", mailrelayCalls)
	}
	gotOTP, err := disp.GetStatus(context.Background(), otpRes.NotificationID)
	if err != nil || gotOTP.Provider != "mailrelay_api" || gotOTP.Status != domain.StatusSent {
		t.Fatalf("otp after fallback = %+v, err=%v", gotOTP, err)
	}
	if _, active := cdStore.GetCooldown(context.Background(), "resend_api"); !active {
		t.Fatalf("expected resend_api cooldown to be active after quota email.failed webhook")
	}

	// Valid email.failed on promotion marks failed without auto-fallback.
	failPromoRec := postWebhook(map[string]any{
		"type":       "email.failed",
		"created_at": time.Now().UTC().Format(time.RFC3339),
		"data":       map[string]any{"email_id": promoRes.ProviderMessageID},
	}, "")
	if failPromoRec.Code != http.StatusOK {
		t.Fatalf("failed promo status = %d, body=%s", failPromoRec.Code, failPromoRec.Body.String())
	}
	gotPromo, err := disp.GetStatus(context.Background(), promoRes.NotificationID)
	if err != nil || gotPromo.Status != domain.StatusFailed || gotPromo.DeliveryEvent != "email.failed" {
		t.Fatalf("promo after email.failed = %+v, err=%v", gotPromo, err)
	}
	if mailrelayCalls != 1 {
		t.Fatalf("mailrelayCalls = %d, want 1 (promotion should not auto-fallback)", mailrelayCalls)
	}

	// Admin DELETE /api/v1/admin/providers/resend_api/cooldown clears cooldown.
	clearReq := httptest.NewRequest(http.MethodDelete, "/api/v1/admin/providers/resend_api/cooldown", nil)
	clearReq.Header.Set("X-API-Key", "test-api-key")
	clearRec := httptest.NewRecorder()
	srv.ServeHTTP(clearRec, clearReq)
	if clearRec.Code != http.StatusOK {
		t.Fatalf("clear cooldown status = %d, body=%s", clearRec.Code, clearRec.Body.String())
	}
	if _, active := cdStore.GetCooldown(context.Background(), "resend_api"); active {
		t.Fatalf("expected resend_api cooldown cleared after admin DELETE")
	}
}
