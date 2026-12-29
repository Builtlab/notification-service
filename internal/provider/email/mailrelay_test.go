package email

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func TestMailrelaySender_SendSuccess(t *testing.T) {
	var (
		gotToken string
		gotReq   mailrelaySendRequest
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/send_emails" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		gotToken = r.Header.Get("x-auth-token")
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"data":{"message_id":"mr_msg_123"}}`))
	}))
	defer srv.Close()

	sender := NewMailrelaySender(MailrelayConfig{
		APIKey:      "mr_secret_token",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@builtlab.io.vn",
		DefaultName: "Builtlab",
		HTTPClient:  srv.Client(),
	})

	res, err := sender.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "ntf_mr_1",
		Channel:        domain.ChannelEmail,
		FromName:       "NutriFit",
		Recipient:      domain.Recipient{Email: "user@example.com", Name: "Danh"},
		Subject:        "Hello Mailrelay",
		BodyHTML:       "<p>Hi!</p>",
		BodyText:       "Hi!",
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if gotToken != "mr_secret_token" {
		t.Errorf("x-auth-token = %q, want mr_secret_token", gotToken)
	}
	if res.Provider != "mailrelay_api" || res.ProviderMessageID != "mr_msg_123" {
		t.Errorf("unexpected result: %+v", res)
	}
	if gotReq.From.Name != "NutriFit" || gotReq.Subject != "Hello Mailrelay" {
		t.Errorf("unexpected payload: %+v", gotReq)
	}
}

func TestMailrelaySender_429RetryAfter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "6")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limit exceeded"}`))
	}))
	defer srv.Close()

	sender := NewMailrelaySender(MailrelayConfig{
		APIKey:      "tok",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@builtlab.io.vn",
		HTTPClient:  srv.Client(),
	})

	_, err := sender.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "ntf_mr_429",
		Channel:        domain.ChannelEmail,
		Recipient:      domain.Recipient{Email: "user@example.com"},
		Subject:        "Hi",
		BodyText:       "Body",
	})
	d, ok := domain.RateLimitRetryAfter(err)
	if !ok || d.Seconds() != 6 {
		t.Fatalf("RateLimitRetryAfter() = (%v, %v), want (6s, true); err=%v", d, ok, err)
	}
}

func TestMailrelaySender_StripsReservedHeaders(t *testing.T) {
	var gotReq mailrelaySendRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"data":{"message_id":"mr_msg_hdr"}}`))
	}))
	defer srv.Close()

	sender := NewMailrelaySender(MailrelayConfig{
		APIKey:      "tok",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@builtlab.io.vn",
		HTTPClient:  srv.Client(),
	})

	_, err := sender.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "ntf_mr_hdr",
		Channel:        domain.ChannelEmail,
		Recipient:      domain.Recipient{Email: "user@example.com"},
		Subject:        "Promo",
		BodyHTML:       "<p>Promo</p>",
		Headers: map[string]string{
			"List-Unsubscribe":      "<https://example.com/unsub>",
			"list-unsubscribe-post": "List-Unsubscribe=One-Click",
			"List-Id":               "promo.example.com",
			"User-Agent":            "custom-ua",
			"X-Campaign-ID":         "cmp_123",
			"X-Trace-ID":            "trace_abc",
		},
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if len(gotReq.Headers) != 2 {
		t.Fatalf("expected 2 non-reserved headers, got %v", gotReq.Headers)
	}
	if gotReq.Headers["X-Campaign-ID"] != "cmp_123" || gotReq.Headers["X-Trace-ID"] != "trace_abc" {
		t.Fatalf("unexpected headers preserved: %v", gotReq.Headers)
	}
	for _, forbidden := range []string{"List-Unsubscribe", "list-unsubscribe-post", "List-Id", "User-Agent"} {
		if _, exists := gotReq.Headers[forbidden]; exists {
			t.Fatalf("reserved header %q should have been stripped", forbidden)
		}
	}
}
