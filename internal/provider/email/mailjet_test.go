package email

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func TestMailjetSender_SendSuccess(t *testing.T) {
	var (
		gotUser string
		gotPass string
		gotReq  mailjetSendRequest
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v3.1/send" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		gotUser, gotPass, _ = r.BasicAuth()
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Messages":[{"Status":"success","To":[{"Email":"user@example.com","MessageUUID":"mj-uuid-123","MessageID":987654}]}]}`))
	}))
	defer srv.Close()

	sender := NewMailjetSender(MailjetConfig{
		APIKey:      "mj_pub_key",
		SecretKey:   "mj_priv_secret",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@builtlab.io.vn",
		DefaultName: "Builtlab",
		HTTPClient:  srv.Client(),
	})

	res, err := sender.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "ntf_mj_1",
		Channel:        domain.ChannelEmail,
		FromName:       "NutriFit",
		Recipient:      domain.Recipient{Email: "user@example.com", Name: "Danh"},
		Subject:        "Hello Mailjet",
		BodyHTML:       "<p>Hi!</p>",
		BodyText:       "Hi!",
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if gotUser != "mj_pub_key" || gotPass != "mj_priv_secret" {
		t.Errorf("BasicAuth = (%q, %q), want (mj_pub_key, mj_priv_secret)", gotUser, gotPass)
	}
	if res.Provider != "mailjet_api" || res.ProviderMessageID != "mj-uuid-123" {
		t.Errorf("unexpected result: %+v", res)
	}
	if len(gotReq.Messages) != 1 || gotReq.Messages[0].From.Name != "NutriFit" || gotReq.Messages[0].CustomID != "ntf_mj_1" {
		t.Errorf("unexpected payload: %+v", gotReq)
	}
}

func TestMailjetSender_429AndErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"ErrorMessage":"Too many requests"}`))
	}))
	defer srv.Close()

	sender := NewMailjetSender(MailjetConfig{
		APIKey:      "k",
		SecretKey:   "s",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@builtlab.io.vn",
		HTTPClient:  srv.Client(),
	})

	_, err := sender.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "ntf_mj_429",
		Channel:        domain.ChannelEmail,
		Recipient:      domain.Recipient{Email: "user@example.com"},
		Subject:        "Hi",
		BodyText:       "Body",
	})
	d, ok := domain.RateLimitRetryAfter(err)
	if !ok || d.Seconds() != 7 {
		t.Fatalf("RateLimitRetryAfter() = (%v, %v), want (7s, true); err=%v", d, ok, err)
	}
}

func TestMailjetSender_SendBatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v3.1/send" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Messages":[{"Status":"success","To":[{"Email":"a@example.com","MessageUUID":"mj-1"}]},{"Status":"error","Errors":[{"ErrorCode":"MJ-001","ErrorMessage":"bad recipient"}]}]}`))
	}))
	defer srv.Close()

	sender := NewMailjetSender(MailjetConfig{
		APIKey:      "k",
		SecretKey:   "s",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@builtlab.io.vn",
		HTTPClient:  srv.Client(),
	})

	results, errs := sender.SendBatch(context.Background(), []domain.RenderedMessage{
		{NotificationID: "ntf_1", Channel: domain.ChannelEmail, Recipient: domain.Recipient{Email: "a@example.com"}, Subject: "A", BodyText: "A"},
		{NotificationID: "ntf_2", Channel: domain.ChannelEmail, Recipient: domain.Recipient{Email: "bad@example.com"}, Subject: "B", BodyText: "B"},
	})
	if errs[0] != nil || results[0].ProviderMessageID != "mj-1" {
		t.Fatalf("item 0 unexpected: res=%+v err=%v", results[0], errs[0])
	}
	if errs[1] == nil {
		t.Fatalf("expected item 1 error, got nil")
	}
}
