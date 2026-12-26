package email

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func TestResendSender_Success(t *testing.T) {
	var gotAuth, gotPath, gotIdemp string
	var gotReq resendSendRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		gotIdemp = r.Header.Get("Idempotency-Key")
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"re_msg_98765"}`))
	}))
	defer srv.Close()

	sender := NewResendSender(ResendConfig{
		APIKey:      "re_test_secret",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@builtlab.io.vn",
		DefaultName: "NutriFit",
		HTTPClient:  srv.Client(),
	})

	res, err := sender.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "ntf_resend_1",
		Channel:        domain.ChannelEmail,
		Recipient:      domain.Recipient{Email: "user@example.com"},
		Subject:        "Welcome",
		BodyText:       "Hello plain",
		BodyHTML:       "<h1>Hello HTML</h1>",
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}

	if gotAuth != "Bearer re_test_secret" {
		t.Errorf("Authorization = %q", gotAuth)
	}
	if gotPath != "/emails" {
		t.Errorf("path = %q, want /emails", gotPath)
	}
	if gotIdemp != "ntf_resend_1" {
		t.Errorf("Idempotency-Key = %q, want ntf_resend_1", gotIdemp)
	}
	if !strings.Contains(gotReq.From, "NutriFit") || !strings.Contains(gotReq.From, "no-reply@builtlab.io.vn") {
		t.Errorf("unexpected from = %q", gotReq.From)
	}
	if res.Provider != "resend_api" || res.ProviderMessageID != "re_msg_98765" || res.Status != domain.StatusSent {
		t.Errorf("unexpected result = %+v", res)
	}
}

func TestResendSender_ErrorClassification(t *testing.T) {
	tests := []struct {
		name          string
		statusCode    int
		wantRetryable bool
	}{
		{name: "400 validation error is permanent", statusCode: http.StatusBadRequest, wantRetryable: false},
		{name: "401 invalid key is permanent", statusCode: http.StatusUnauthorized, wantRetryable: false},
		{name: "422 unprocessable is permanent", statusCode: http.StatusUnprocessableEntity, wantRetryable: false},
		{name: "429 rate limit is retryable", statusCode: http.StatusTooManyRequests, wantRetryable: true},
		{name: "503 unavailable is retryable", statusCode: http.StatusServiceUnavailable, wantRetryable: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(`{"statusCode":400,"name":"validation_error","message":"failed"}`))
			}))
			defer srv.Close()

			sender := NewResendSender(ResendConfig{
				APIKey:      "re_test_secret",
				BaseURL:     srv.URL,
				DefaultFrom: "no-reply@builtlab.io.vn",
				HTTPClient:  srv.Client(),
			})

			_, err := sender.Send(context.Background(), domain.RenderedMessage{
				NotificationID: "ntf_1",
				Channel:        domain.ChannelEmail,
				Recipient:      domain.Recipient{Email: "user@example.com"},
				Subject:        "Hi",
				BodyText:       "Body",
			})
			if err == nil {
				t.Fatalf("expected error for status %d", tc.statusCode)
			}
			if got := domain.IsRetryable(err); got != tc.wantRetryable {
				t.Errorf("IsRetryable() = %v, want %v (err=%v)", got, tc.wantRetryable, err)
			}
		})
	}
}

func TestResendSender_429RetryAfter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"statusCode":429,"name":"rate_limit_exceeded","message":"Too many requests"}`))
	}))
	defer srv.Close()

	sender := NewResendSender(ResendConfig{
		APIKey:      "re_test_secret",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@builtlab.io.vn",
		HTTPClient:  srv.Client(),
	})

	_, err := sender.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "ntf_429",
		Channel:        domain.ChannelEmail,
		Recipient:      domain.Recipient{Email: "user@example.com"},
		Subject:        "Hi",
		BodyText:       "Body",
	})
	d, ok := domain.RateLimitRetryAfter(err)
	if !ok {
		t.Fatalf("expected RateLimitRetryAfter=true, got false (err=%v)", err)
	}
	if d.Seconds() != 5 {
		t.Fatalf("expected 5s retry-after, got %v", d)
	}
}
