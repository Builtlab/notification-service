package fcm

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func generateTestServiceAccountJSON(t *testing.T, projectID, tokenURL string) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal pkcs8: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	raw, _ := json.Marshal(map[string]string{
		"project_id":   projectID,
		"client_email": "firebase-adminsdk@" + projectID + ".iam.gserviceaccount.com",
		"private_key":  string(pemBytes),
		"token_uri":    tokenURL,
	})
	return string(raw)
}

func TestFCMSenderOAuth2CacheAndPayload(t *testing.T) {
	var tokenCalls int32
	var fcmCalls int32
	var lastPayload map[string]any

	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&tokenCalls, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.test-token","expires_in":3600}`))
	}))
	defer oauthSrv.Close()

	fcmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&fcmCalls, 1)
		if r.URL.Path != "/v1/projects/renthouse-eb8b4/messages:send" {
			t.Fatalf("unexpected fcm path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer ya29.test-token" {
			t.Fatalf("unexpected auth header: %s", r.Header.Get("Authorization"))
		}
		_ = json.NewDecoder(r.Body).Decode(&lastPayload)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"projects/renthouse-eb8b4/messages/0:123456789"}`))
	}))
	defer fcmSrv.Close()

	saJSON := generateTestServiceAccountJSON(t, "renthouse-eb8b4", oauthSrv.URL)
	sender, err := NewSender(Config{
		ServiceAccountJSON: saJSON,
		BaseURL:            fcmSrv.URL,
	})
	if err != nil {
		t.Fatalf("NewSender failed: %v", err)
	}

	msg := domain.RenderedMessage{
		NotificationID: "ntf_abc",
		AppID:          "smart-rent",
		Channel:        domain.ChannelFCM,
		Recipient:      domain.Recipient{DeviceToken: "device_tok_001"},
		Subject:        "Mã OTP ký điện tử",
		BodyText:       "Mã xác thực của bạn là 123456",
		Metadata:       map[string]string{"reference_type": "econtract_otp", "reference_id": "99"},
	}

	res1, err := sender.Send(context.Background(), msg)
	if err != nil {
		t.Fatalf("first send failed: %v", err)
	}
	if res1.Provider != "fcm_v1" || res1.Status != domain.StatusSent || res1.ProviderMessageID == "" {
		t.Fatalf("unexpected result: %+v", res1)
	}

	// Second send must reuse cached OAuth2 token
	if _, err := sender.Send(context.Background(), msg); err != nil {
		t.Fatalf("second send failed: %v", err)
	}
	if atomic.LoadInt32(&tokenCalls) != 1 {
		t.Fatalf("expected 1 cached oauth token call, got %d", tokenCalls)
	}
	if atomic.LoadInt32(&fcmCalls) != 2 {
		t.Fatalf("expected 2 fcm calls, got %d", fcmCalls)
	}

	m := lastPayload["message"].(map[string]any)
	if m["token"] != "device_tok_001" {
		t.Fatalf("unexpected token: %v", m["token"])
	}
	data := m["data"].(map[string]any)
	if data["reference_type"] != "econtract_otp" || data["notification_id"] != "ntf_abc" {
		t.Fatalf("unexpected data map: %+v", data)
	}
}

func TestFCMSenderErrorsAndMultiAppRouter(t *testing.T) {
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"ya29.tok","expires_in":3600}`))
	}))
	defer oauthSrv.Close()

	fcmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/projects/smart-rent-proj/messages:send" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":503,"message":"backend unavailable","status":"UNAVAILABLE"}}`))
	}))
	defer fcmSrv.Close()

	smartRentSender, err := NewSender(Config{
		ServiceAccountJSON: generateTestServiceAccountJSON(t, "smart-rent-proj", oauthSrv.URL),
		BaseURL:            fcmSrv.URL,
	})
	if err != nil {
		t.Fatalf("smartRentSender init: %v", err)
	}
	defaultSender, err := NewSender(Config{
		ServiceAccountJSON: generateTestServiceAccountJSON(t, "default-proj", oauthSrv.URL),
		BaseURL:            fcmSrv.URL,
	})
	if err != nil {
		t.Fatalf("defaultSender init: %v", err)
	}

	router := NewRouterSender(map[string]*Sender{"smart-rent": smartRentSender}, defaultSender)

	// 404 -> non-retryable DeliveryError
	_, err = router.Send(context.Background(), domain.RenderedMessage{
		AppID:     "smart-rent",
		Channel:   domain.ChannelFCM,
		Recipient: domain.Recipient{DeviceToken: "dead_tok"},
		Subject:   "Hi",
		BodyText:  "Test",
	})
	var dErr *domain.DeliveryError
	if !errors.As(err, &dErr) || dErr.Retryable {
		t.Fatalf("expected non-retryable DeliveryError for 404, got: %v", err)
	}

	// Other app falls back to defaultSender -> 503 -> retryable DeliveryError
	_, err = router.Send(context.Background(), domain.RenderedMessage{
		AppID:     "other-app",
		Channel:   domain.ChannelFCM,
		Recipient: domain.Recipient{DeviceToken: "live_tok"},
		Subject:   "Hi",
		BodyText:  "Test",
	})
	if !errors.As(err, &dErr) || !dErr.Retryable {
		t.Fatalf("expected retryable DeliveryError for 503, got: %v", err)
	}
}
