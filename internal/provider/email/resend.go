package email

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// ResendConfig configures the Resend REST API email sender.
type ResendConfig struct {
	APIKey      string
	BaseURL     string
	HTTPTimeout time.Duration
	DefaultFrom string
	DefaultName string
	HTTPClient  *http.Client // optional override for tests
}

// ResendSender delivers emails via Resend REST API (POST /emails).
type ResendSender struct {
	cfg    ResendConfig
	client *http.Client
}

// NewResendSender initializes a Resend REST API email sender.
func NewResendSender(cfg ResendConfig) *ResendSender {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.resend.com"
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 10 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: cfg.HTTPTimeout}
	}
	return &ResendSender{
		cfg:    cfg,
		client: client,
	}
}

func (s *ResendSender) Channel() domain.Channel { return domain.ChannelEmail }
func (s *ResendSender) Name() string            { return "resend_api" }

type resendSendRequest struct {
	From    string            `json:"from"`
	To      []string          `json:"to"`
	CC      []string          `json:"cc,omitempty"`
	BCC     []string          `json:"bcc,omitempty"`
	ReplyTo string            `json:"reply_to,omitempty"`
	Subject string            `json:"subject"`
	HTML    string            `json:"html,omitempty"`
	Text    string            `json:"text,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

type resendSendResponse struct {
	ID         string `json:"id"`
	StatusCode int    `json:"statusCode"`
	Name       string `json:"name"`
	Message    string `json:"message"`
}

// Send dispatches an email through the Resend REST API.
func (s *ResendSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	from := formatAddress(
		firstNonEmpty(msg.From, s.cfg.DefaultFrom),
		firstNonEmpty(msg.FromName, s.cfg.DefaultName),
	)

	payload := resendSendRequest{
		From:    from,
		To:      []string{msg.Recipient.Email},
		CC:      msg.Recipient.CC,
		BCC:     msg.Recipient.BCC,
		ReplyTo: msg.Recipient.ReplyTo,
		Subject: msg.Subject,
		HTML:    msg.BodyHTML,
		Text:    msg.BodyText,
		Headers: msg.Headers,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("marshal request: %w", err),
		}
	}

	endpoint := s.cfg.BaseURL + "/emails"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("build request: %w", err),
		}
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if msg.NotificationID != "" {
		req.Header.Set("Idempotency-Key", msg.NotificationID)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: true,
			Err:       fmt.Errorf("http call failed: %w", err),
		}
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: resp.StatusCode,
			Retryable:  true,
			Err:        fmt.Errorf("read response: %w", err),
		}
	}

	var rResp resendSendResponse
	_ = json.Unmarshal(respBody, &rResp)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 || rResp.ID == "" {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		errMsg := strings.TrimSpace(string(respBody))
		if rResp.Message != "" {
			if rResp.Name != "" {
				errMsg = fmt.Sprintf("[%s] %s", rResp.Name, rResp.Message)
			} else {
				errMsg = rResp.Message
			}
		}
		var retryAfter time.Duration
		if resp.StatusCode == http.StatusTooManyRequests {
			retryAfter = parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		}
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: resp.StatusCode,
			Retryable:  retryable,
			RetryAfter: retryAfter,
			Err:        fmt.Errorf("resend api error: %s", errMsg),
		}
	}

	return domain.SendResult{
		NotificationID:    msg.NotificationID,
		Channel:           domain.ChannelEmail,
		Provider:          s.Name(),
		ProviderMessageID: rResp.ID,
		Status:            domain.StatusSent,
		UpdatedAt:         time.Now().UTC(),
	}, nil
}

func parseRetryAfterHeader(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 2 * time.Second
	}
	if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(raw); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 2 * time.Second
}
