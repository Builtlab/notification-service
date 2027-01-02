package fcm

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

const (
	defaultFCMBaseURL  = "https://fcm.googleapis.com"
	defaultTokenURL    = "https://oauth2.googleapis.com/token"
	fcmMessagingScope  = "https://www.googleapis.com/auth/firebase.messaging"
	defaultHTTPTimeout = 10 * time.Second
)

// Config holds Firebase Service Account credentials for FCM HTTP v1.
type Config struct {
	ProjectID            string
	ClientEmail          string
	PrivateKey           string
	ServiceAccountPath   string
	ServiceAccountJSON   string
	ServiceAccountBase64 string
	BaseURL              string
	TokenURL             string
	HTTPTimeout          time.Duration
}

type serviceAccountFile struct {
	ProjectID   string `json:"project_id"`
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
	TokenURI    string `json:"token_uri"`
}

// Sender delivers push notifications via Firebase Cloud Messaging HTTP v1 API using
// zero-dependency Google Service Account OAuth2 JWT authentication.
type Sender struct {
	projectID   string
	clientEmail string
	privateKey  *rsa.PrivateKey
	baseURL     string
	tokenURL    string
	httpClient  *http.Client

	mu          sync.RWMutex
	accessToken string
	tokenExpiry time.Time
}

// NewSender initializes a real FCM HTTP v1 sender from JSON, base64, file path, or explicit fields.
func NewSender(cfg Config) (*Sender, error) {
	var sa serviceAccountFile

	rawJSON := strings.TrimSpace(cfg.ServiceAccountJSON)
	if rawJSON == "" && strings.TrimSpace(cfg.ServiceAccountBase64) != "" {
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(cfg.ServiceAccountBase64))
		if err != nil {
			return nil, fmt.Errorf("decode fcm service_account_base64: %w", err)
		}
		rawJSON = string(decoded)
	}
	if rawJSON == "" && strings.TrimSpace(cfg.ServiceAccountPath) != "" {
		b, err := os.ReadFile(strings.TrimSpace(cfg.ServiceAccountPath))
		if err != nil {
			return nil, fmt.Errorf("read fcm service_account_path: %w", err)
		}
		rawJSON = string(b)
	}
	if rawJSON != "" {
		if err := json.Unmarshal([]byte(rawJSON), &sa); err != nil {
			return nil, fmt.Errorf("parse fcm service account json: %w", err)
		}
	}

	projectID := strings.TrimSpace(cfg.ProjectID)
	if projectID == "" {
		projectID = strings.TrimSpace(sa.ProjectID)
	}
	clientEmail := strings.TrimSpace(cfg.ClientEmail)
	if clientEmail == "" {
		clientEmail = strings.TrimSpace(sa.ClientEmail)
	}
	privKeyPEM := strings.TrimSpace(cfg.PrivateKey)
	if privKeyPEM == "" {
		privKeyPEM = strings.TrimSpace(sa.PrivateKey)
	}
	privKeyPEM = strings.ReplaceAll(privKeyPEM, `\n`, "\n")

	if projectID == "" || clientEmail == "" || privKeyPEM == "" {
		return nil, fmt.Errorf("%w: fcm requires project_id, client_email, and private_key", domain.ErrProviderNotConfigured)
	}

	rsaKey, err := parseRSAPrivateKey(privKeyPEM)
	if err != nil {
		return nil, fmt.Errorf("parse fcm private_key: %w", err)
	}

	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		baseURL = defaultFCMBaseURL
	}
	tokenURL := strings.TrimSpace(cfg.TokenURL)
	if tokenURL == "" {
		tokenURL = strings.TrimSpace(sa.TokenURI)
	}
	if tokenURL == "" {
		tokenURL = defaultTokenURL
	}
	timeout := cfg.HTTPTimeout
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}

	return &Sender{
		projectID:   projectID,
		clientEmail: clientEmail,
		privateKey:  rsaKey,
		baseURL:     baseURL,
		tokenURL:    tokenURL,
		httpClient:  &http.Client{Timeout: timeout},
	}, nil
}

func (s *Sender) Channel() domain.Channel { return domain.ChannelFCM }
func (s *Sender) Name() string            { return "fcm_v1" }
func (s *Sender) ProjectID() string       { return s.projectID }

func (s *Sender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	token := strings.TrimSpace(msg.Recipient.DeviceToken)
	if token == "" {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("%w: missing recipient.device_token", domain.ErrInvalidInput),
		}
	}

	payload := buildFCMv1Payload(msg, token)
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("marshal fcm payload: %w", err),
		}
	}

	// Allow a single automatic retry if the cached OAuth2 access token is rejected with 401.
	for attempt := 0; attempt < 2; attempt++ {
		accessToken, err := s.getAccessToken(ctx, attempt > 0)
		if err != nil {
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:  s.Name(),
				Retryable: true,
				Err:       fmt.Errorf("fcm oauth2 token: %w", err),
			}
		}

		endpoint := fmt.Sprintf("%s/v1/projects/%s/messages:send", s.baseURL, s.projectID)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:  s.Name(),
				Retryable: false,
				Err:       err,
			}
		}
		req.Header.Set("Authorization", "Bearer "+accessToken)
		req.Header.Set("Content-Type", "application/json; charset=UTF-8")

		resp, err := s.httpClient.Do(req)
		if err != nil {
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:  s.Name(),
				Retryable: true,
				Err:       fmt.Errorf("fcm http send: %w", err),
			}
		}
		rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()

		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			s.clearCachedToken()
			continue
		}

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			var okResp struct {
				Name string `json:"name"`
			}
			_ = json.Unmarshal(rawResp, &okResp)
			return domain.SendResult{
				Channel:           domain.ChannelFCM,
				Provider:          s.Name(),
				ProviderMessageID: okResp.Name,
				Status:            domain.StatusSent,
			}, nil
		}

		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: resp.StatusCode,
			Retryable:  retryable,
			Err:        fmt.Errorf("fcm http %d: %s", resp.StatusCode, extractFCMError(rawResp)),
		}
	}

	return domain.SendResult{}, &domain.DeliveryError{
		Provider:  s.Name(),
		Retryable: true,
		Err:       fmt.Errorf("fcm send failed after oauth token refresh"),
	}
}

func buildFCMv1Payload(msg domain.RenderedMessage, deviceToken string) map[string]any {
	title := strings.TrimSpace(msg.Subject)
	if title == "" {
		title = "Thông báo mới"
	}
	body := strings.TrimSpace(msg.BodyText)
	if body == "" {
		body = title
	}

	dataMap := make(map[string]string, len(msg.Metadata)+3)
	for k, v := range msg.Metadata {
		if strings.TrimSpace(k) != "" {
			dataMap[k] = v
		}
	}
	if msg.NotificationID != "" {
		dataMap["notification_id"] = msg.NotificationID
	}
	dataMap["title"] = title
	dataMap["body"] = body

	return map[string]any{
		"message": map[string]any{
			"token": deviceToken,
			"notification": map[string]any{
				"title": title,
				"body":  body,
			},
			"data": dataMap,
			"android": map[string]any{
				"priority": "HIGH",
				"notification": map[string]any{
					"channel_id": "high_importance_channel",
					"sound":      "default",
				},
			},
			"apns": map[string]any{
				"headers": map[string]string{
					"apns-priority": "10",
				},
				"payload": map[string]any{
					"aps": map[string]any{
						"sound": "default",
						"badge": 1,
					},
				},
			},
		},
	}
}

func (s *Sender) clearCachedToken() {
	s.mu.Lock()
	s.accessToken = ""
	s.tokenExpiry = time.Time{}
	s.mu.Unlock()
}

func (s *Sender) getAccessToken(ctx context.Context, forceRefresh bool) (string, error) {
	if !forceRefresh {
		s.mu.RLock()
		if s.accessToken != "" && time.Now().Add(2*time.Minute).Before(s.tokenExpiry) {
			tok := s.accessToken
			s.mu.RUnlock()
			return tok, nil
		}
		s.mu.RUnlock()
	}

	assertion, err := s.signJWTAssertion()
	if err != nil {
		return "", err
	}

	form := url.Values{}
	form.Set("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
	form.Set("assertion", assertion)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("oauth2 token exchange HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	var tokenResp struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.Unmarshal(raw, &tokenResp); err != nil || tokenResp.AccessToken == "" {
		return "", fmt.Errorf("invalid oauth2 token response")
	}
	ttl := time.Duration(tokenResp.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = 55 * time.Minute
	}

	s.mu.Lock()
	s.accessToken = tokenResp.AccessToken
	s.tokenExpiry = time.Now().Add(ttl)
	s.mu.Unlock()
	return tokenResp.AccessToken, nil
}

func (s *Sender) signJWTAssertion() (string, error) {
	now := time.Now().Unix()
	headerJSON, _ := json.Marshal(map[string]string{
		"alg": "RS256",
		"typ": "JWT",
	})
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss":   s.clientEmail,
		"scope": fcmMessagingScope,
		"aud":   s.tokenURL,
		"iat":   now,
		"exp":   now + 3600,
	})

	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(claimsJSON)

	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, s.privateKey, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign rsa jwt assertion: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func parseRSAPrivateKey(pemStr string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemStr))
	if block == nil {
		return nil, fmt.Errorf("invalid PEM block")
	}
	if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := key.(*rsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("PKCS8 key is not RSA")
		}
		return rsaKey, nil
	}
	return x509.ParsePKCS1PrivateKey(block.Bytes)
}

func extractFCMError(raw []byte) string {
	var parsed struct {
		Error struct {
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &parsed); err == nil && (parsed.Error.Status != "" || parsed.Error.Message != "") {
		return strings.TrimSpace(parsed.Error.Status + ": " + parsed.Error.Message)
	}
	return strings.TrimSpace(string(raw))
}

// RouterSender routes FCM push messages per app_id (e.g. smart-rent -> renthouse-eb8b4)
// with fallback to a default global Firebase project sender.
type RouterSender struct {
	byApp         map[string]*Sender
	defaultSender *Sender
}

func NewRouterSender(byApp map[string]*Sender, defaultSender *Sender) *RouterSender {
	normalized := make(map[string]*Sender, len(byApp))
	for k, v := range byApp {
		clean := strings.ToLower(strings.TrimSpace(k))
		if clean != "" && v != nil {
			normalized[clean] = v
		}
	}
	return &RouterSender{
		byApp:         normalized,
		defaultSender: defaultSender,
	}
}

func (r *RouterSender) Channel() domain.Channel { return domain.ChannelFCM }
func (r *RouterSender) Name() string            { return "fcm_v1" }

func (r *RouterSender) HasAnySender() bool {
	return r != nil && (r.defaultSender != nil || len(r.byApp) > 0)
}

func (r *RouterSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	if r != nil {
		if s, ok := r.byApp[strings.ToLower(strings.TrimSpace(msg.AppID))]; ok && s != nil {
			return s.Send(ctx, msg)
		}
		if r.defaultSender != nil {
			return r.defaultSender.Send(ctx, msg)
		}
	}
	return domain.SendResult{}, &domain.DeliveryError{
		Provider:  "fcm_v1",
		Retryable: false,
		Err:       fmt.Errorf("%w: no FCM provider configured for app_id=%q", domain.ErrProviderNotConfigured, msg.AppID),
	}
}
