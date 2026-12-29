package email

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// MailrelayConfig configures the Mailrelay REST API v1 email sender.
type MailrelayConfig struct {
	APIKey      string
	BaseURL     string // e.g. https://youraccount.ipzmarketing.com
	HTTPTimeout time.Duration
	DefaultFrom string
	DefaultName string
	HTTPClient  *http.Client // optional override for tests
}

// MailrelaySender delivers emails via Mailrelay REST API (POST /api/v1/send_emails).
type MailrelaySender struct {
	cfg    MailrelayConfig
	client *http.Client
}

// NewMailrelaySender initializes a Mailrelay REST API v1 email sender.
func NewMailrelaySender(cfg MailrelayConfig) *MailrelaySender {
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 10 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = newPooledHTTPClient(cfg.HTTPTimeout)
	}
	return &MailrelaySender{
		cfg:    cfg,
		client: client,
	}
}

func (s *MailrelaySender) Channel() domain.Channel { return domain.ChannelEmail }
func (s *MailrelaySender) Name() string            { return "mailrelay_api" }

type mailrelayAddress struct {
	Email string `json:"email"`
	Name  string `json:"name,omitempty"`
}

type mailrelaySendRequest struct {
	From     mailrelayAddress   `json:"from"`
	To       []mailrelayAddress `json:"to"`
	ReplyTo  string             `json:"reply_to,omitempty"`
	Subject  string             `json:"subject"`
	HTMLPart string             `json:"html_part,omitempty"`
	TextPart string             `json:"text_part,omitempty"`
	Headers  map[string]string  `json:"headers,omitempty"`
}

type mailrelaySendResponse struct {
	Data struct {
		MessageID string `json:"message_id"`
	} `json:"data"`
	Errors any    `json:"errors"`
	Error  string `json:"error"`
}

// mailrelayReservedHeaders lists header names (lowercase) that Mailrelay REST API v1
// rejects with HTTP 422 ("header is reserved and can't be set").
var mailrelayReservedHeaders = map[string]struct{}{
	"authentication-results": {},
	"bcc":                    {},
	"cc":                     {},
	"dkim-signature":         {},
	"date":                   {},
	"delivered-to":           {},
	"domainkey-status":       {},
	"from":                   {},
	"list-id":                {},
	"list-unsubscribe":       {},
	"list-unsubscribe-post":  {},
	"received":               {},
	"received-spf":           {},
	"return-path":            {},
	"sender":                 {},
	"subject":                {},
	"to":                     {},
	"user-agent":             {},
}

func sanitizeMailrelayHeaders(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	filtered := make(map[string]string, len(headers))
	for k, v := range headers {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			continue
		}
		if _, reserved := mailrelayReservedHeaders[strings.ToLower(trimmedKey)]; reserved {
			continue
		}
		filtered[trimmedKey] = v
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

// Send dispatches an email through the Mailrelay REST API.
func (s *MailrelaySender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	if s.cfg.BaseURL == "" {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("mailrelay base_url is not configured"),
		}
	}

	payload := mailrelaySendRequest{
		From: mailrelayAddress{
			Email: firstNonEmpty(msg.From, s.cfg.DefaultFrom),
			Name:  firstNonEmpty(msg.FromName, s.cfg.DefaultName),
		},
		To: []mailrelayAddress{
			{Email: msg.Recipient.Email, Name: msg.Recipient.Name},
		},
		ReplyTo:  strings.TrimSpace(msg.Recipient.ReplyTo),
		Subject:  msg.Subject,
		HTMLPart: msg.BodyHTML,
		TextPart: msg.BodyText,
		Headers:  sanitizeMailrelayHeaders(msg.Headers),
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("marshal request: %w", err),
		}
	}

	endpoint := s.cfg.BaseURL + "/api/v1/send_emails"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("build request: %w", err),
		}
	}
	req.Header.Set("x-auth-token", s.cfg.APIKey)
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

	var mrResp mailrelaySendResponse
	_ = json.Unmarshal(respBody, &mrResp)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errMsg := strings.TrimSpace(string(respBody))
		if mrResp.Error != "" {
			errMsg = mrResp.Error
		}
		errLower := strings.ToLower(errMsg)
		isTempLimit := resp.StatusCode == http.StatusTooManyRequests ||
			(resp.StatusCode == http.StatusUnprocessableEntity &&
				(strings.Contains(errLower, "temporary sending limit") ||
					strings.Contains(errLower, "try again later") ||
					strings.Contains(errLower, "rate limit") ||
					strings.Contains(errLower, "quota")))

		statusCode := resp.StatusCode
		retryable := isTempLimit || resp.StatusCode >= 500
		var retryAfter time.Duration
		if isTempLimit {
			statusCode = http.StatusTooManyRequests
			retryAfter = parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		}
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: statusCode,
			Retryable:  retryable,
			RetryAfter: retryAfter,
			Err:        fmt.Errorf("mailrelay api error: %s", errMsg),
		}
	}

	return domain.SendResult{
		NotificationID:    msg.NotificationID,
		Channel:           domain.ChannelEmail,
		Provider:          s.Name(),
		ProviderMessageID: mrResp.Data.MessageID,
		Status:            domain.StatusSent,
		UpdatedAt:         time.Now().UTC(),
	}, nil
}
