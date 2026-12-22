package email

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func TestCloudflareSender_Success(t *testing.T) {
	var gotAuth string
	var gotPath string
	var gotReq cloudflareSendRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true,"result":{"message_id":"cf-msg-123"}}`))
	}))
	defer srv.Close()

	sender := NewCloudflareSender(CloudflareConfig{
		AccountID:   "acc-42",
		APIToken:    "tok-secret",
		BaseURL:     srv.URL,
		DefaultFrom: "no-reply@example.com",
		DefaultName: "Notif Service",
		HTTPClient:  srv.Client(),
	})

	res, err := sender.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "n-1",
		Channel:        domain.ChannelEmail,
		Recipient:      domain.Recipient{Email: "alice@example.com"},
		Subject:        "Hello",
		BodyText:       "Plain body",
		BodyHTML:       "<p>HTML body</p>",
	})
	if err != nil {
		t.Fatalf("Send() unexpected error: %v", err)
	}

	if gotAuth != "Bearer tok-secret" {
		t.Errorf("Authorization = %q, want Bearer tok-secret", gotAuth)
	}
	if gotPath != "/accounts/acc-42/email/sending/send" {
		t.Errorf("path = %q", gotPath)
	}
	if len(gotReq.To) != 1 || gotReq.To[0] != "alice@example.com" {
		t.Errorf("to = %v", gotReq.To)
	}
	fromMap, ok := gotReq.From.(map[string]any)
	if !ok || fromMap["address"] != "no-reply@example.com" || fromMap["name"] != "Notif Service" {
		t.Errorf("from = %#v, want object with address and name", gotReq.From)
	}
	if res.ProviderMessageID != "cf-msg-123" || res.Status != domain.StatusSent {
		t.Errorf("unexpected result: %+v", res)
	}
}

func TestCloudflareSender_ErrorClassification(t *testing.T) {
	tests := []struct {
		name          string
		statusCode    int
		wantRetryable bool
	}{
		{name: "400 bad request is permanent", statusCode: http.StatusBadRequest, wantRetryable: false},
		{name: "401 unauthorized is permanent", statusCode: http.StatusUnauthorized, wantRetryable: false},
		{name: "429 rate limit is retryable", statusCode: http.StatusTooManyRequests, wantRetryable: true},
		{name: "503 unavailable is retryable", statusCode: http.StatusServiceUnavailable, wantRetryable: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(`{"success":false,"errors":[{"code":1000,"message":"fail"}]}`))
			}))
			defer srv.Close()

			sender := NewCloudflareSender(CloudflareConfig{
				AccountID:   "acc-42",
				APIToken:    "tok-secret",
				BaseURL:     srv.URL,
				DefaultFrom: "no-reply@example.com",
				HTTPClient:  srv.Client(),
			})

			_, err := sender.Send(context.Background(), domain.RenderedMessage{
				NotificationID: "n-1",
				Channel:        domain.ChannelEmail,
				Recipient:      domain.Recipient{Email: "alice@example.com"},
				Subject:        "Hello",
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
