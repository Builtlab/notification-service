package email

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/mail"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// CloudflareConfig configures the Cloudflare Email Service REST API sender.
type CloudflareConfig struct {
	AccountID   string
	APIToken    string
	BaseURL     string
	HTTPTimeout time.Duration
	DefaultFrom string
	DefaultName string
	HTTPClient  *http.Client // optional override for tests
}

// CloudflareSender sends emails via Cloudflare Email Service REST API:
// POST /accounts/{account_id}/email/sending/send
type CloudflareSender struct {
	cfg    CloudflareConfig
	client *http.Client
}

// NewCloudflareSender initializes a Cloudflare Email API sender.
func NewCloudflareSender(cfg CloudflareConfig) *CloudflareSender {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.cloudflare.com/client/v4"
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 10 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: cfg.HTTPTimeout}
	}
	return &CloudflareSender{
		cfg:    cfg,
		client: client,
	}
}

func (s *CloudflareSender) Channel() domain.Channel { return domain.ChannelEmail }
func (s *CloudflareSender) Name() string            { return "cloudflare_api" }

type cloudflareAddress struct {
	Address string `json:"address"`
	Name    string `json:"name,omitempty"`
}

type cloudflareSendRequest struct {
	From    any               `json:"from"`
	To      []string          `json:"to"`
	CC      []string          `json:"cc,omitempty"`
	BCC     []string          `json:"bcc,omitempty"`
	ReplyTo string            `json:"reply_to,omitempty"`
	Subject string            `json:"subject"`
	HTML    string            `json:"html,omitempty"`
	Text    string            `json:"text,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

type cloudflareSendResponse struct {
	Success bool `json:"success"`
	Result  struct {
		ID        string `json:"id"`
		MessageID string `json:"message_id"`
	} `json:"result"`
	Errors []struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"errors"`
}

// Send dispatches an email through Cloudflare Email Service REST API.
func (s *CloudflareSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	fromAddr := firstNonEmpty(msg.From, s.cfg.DefaultFrom)
	fromName := firstNonEmpty(msg.FromName, s.cfg.DefaultName)
	var from any = fromAddr
	if fromName != "" {
		from = cloudflareAddress{Address: fromAddr, Name: fromName}
	}

	payload := cloudflareSendRequest{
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

	endpoint := fmt.Sprintf("%s/accounts/%s/email/sending/send", s.cfg.BaseURL, s.cfg.AccountID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("build request: %w", err),
		}
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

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

	var cfResp cloudflareSendResponse
	_ = json.Unmarshal(respBody, &cfResp)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 || !cfResp.Success {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		errMsg := strings.TrimSpace(string(respBody))
		if len(cfResp.Errors) > 0 {
			errMsg = fmt.Sprintf("[%d] %s", cfResp.Errors[0].Code, cfResp.Errors[0].Message)
		}
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: resp.StatusCode,
			Retryable:  retryable,
			Err:        fmt.Errorf("cloudflare api error: %s", errMsg),
		}
	}

	msgID := firstNonEmpty(cfResp.Result.MessageID, cfResp.Result.ID)
	now := time.Now().UTC()
	return domain.SendResult{
		NotificationID:    msg.NotificationID,
		Channel:           domain.ChannelEmail,
		Provider:          s.Name(),
		ProviderMessageID: msgID,
		Status:            domain.StatusSent,
		UpdatedAt:         now,
	}, nil
}

func formatAddress(addr, name string) string {
	addr = strings.TrimSpace(addr)
	name = strings.TrimSpace(name)
	if name == "" {
		return addr
	}
	return (&mail.Address{Name: name, Address: addr}).String()
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
