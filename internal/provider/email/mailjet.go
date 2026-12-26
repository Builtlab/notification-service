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

// MailjetConfig configures the Mailjet Send API v3.1 email sender.
type MailjetConfig struct {
	APIKey      string
	SecretKey   string
	BaseURL     string
	HTTPTimeout time.Duration
	DefaultFrom string
	DefaultName string
	HTTPClient  *http.Client // optional override for tests
}

// MailjetSender delivers emails via Mailjet Send API v3.1 (POST /v3.1/send).
type MailjetSender struct {
	cfg    MailjetConfig
	client *http.Client
}

// NewMailjetSender initializes a Mailjet REST API v3.1 email sender.
func NewMailjetSender(cfg MailjetConfig) *MailjetSender {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.mailjet.com"
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 10 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = newPooledHTTPClient(cfg.HTTPTimeout)
	}
	return &MailjetSender{
		cfg:    cfg,
		client: client,
	}
}

func (s *MailjetSender) Channel() domain.Channel { return domain.ChannelEmail }
func (s *MailjetSender) Name() string            { return "mailjet_api" }

type mailjetAddress struct {
	Email string `json:"Email"`
	Name  string `json:"Name,omitempty"`
}

type mailjetMessage struct {
	From     mailjetAddress    `json:"From"`
	To       []mailjetAddress  `json:"To"`
	Cc       []mailjetAddress  `json:"Cc,omitempty"`
	Bcc      []mailjetAddress  `json:"Bcc,omitempty"`
	ReplyTo  *mailjetAddress   `json:"ReplyTo,omitempty"`
	Subject  string            `json:"Subject"`
	TextPart string            `json:"TextPart,omitempty"`
	HTMLPart string            `json:"HTMLPart,omitempty"`
	CustomID string            `json:"CustomID,omitempty"`
	Headers  map[string]string `json:"Headers,omitempty"`
}

type mailjetSendRequest struct {
	Messages []mailjetMessage `json:"Messages"`
}

type mailjetErrorDetail struct {
	ErrorCode    string `json:"ErrorCode"`
	StatusCode   int    `json:"StatusCode"`
	ErrorMessage string `json:"ErrorMessage"`
}

type mailjetRecipientResult struct {
	Email       string `json:"Email"`
	MessageUUID string `json:"MessageUUID"`
	MessageID   int64  `json:"MessageID"`
}

type mailjetMessageResult struct {
	Status string                   `json:"Status"`
	To     []mailjetRecipientResult `json:"To"`
	Errors []mailjetErrorDetail     `json:"Errors"`
}

type mailjetSendResponse struct {
	Messages     []mailjetMessageResult `json:"Messages"`
	ErrorMessage string                 `json:"ErrorMessage"`
	StatusCode   int                    `json:"StatusCode"`
}

// Send dispatches an email through the Mailjet Send API v3.1.
func (s *MailjetSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	fromAddr := firstNonEmpty(msg.From, s.cfg.DefaultFrom)
	fromName := firstNonEmpty(msg.FromName, s.cfg.DefaultName)

	m := mailjetMessage{
		From:     mailjetAddress{Email: fromAddr, Name: fromName},
		To:       []mailjetAddress{{Email: msg.Recipient.Email, Name: msg.Recipient.Name}},
		Subject:  msg.Subject,
		TextPart: msg.BodyText,
		HTMLPart: msg.BodyHTML,
		CustomID: msg.NotificationID,
		Headers:  msg.Headers,
	}
	for _, cc := range msg.Recipient.CC {
		if strings.TrimSpace(cc) != "" {
			m.Cc = append(m.Cc, mailjetAddress{Email: strings.TrimSpace(cc)})
		}
	}
	for _, bcc := range msg.Recipient.BCC {
		if strings.TrimSpace(bcc) != "" {
			m.Bcc = append(m.Bcc, mailjetAddress{Email: strings.TrimSpace(bcc)})
		}
	}
	if strings.TrimSpace(msg.Recipient.ReplyTo) != "" {
		m.ReplyTo = &mailjetAddress{Email: strings.TrimSpace(msg.Recipient.ReplyTo)}
	}

	body, err := json.Marshal(mailjetSendRequest{Messages: []mailjetMessage{m}})
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("marshal request: %w", err),
		}
	}

	endpoint := s.cfg.BaseURL + "/v3.1/send"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("build request: %w", err),
		}
	}
	req.SetBasicAuth(s.cfg.APIKey, s.cfg.SecretKey)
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

	var mjResp mailjetSendResponse
	_ = json.Unmarshal(respBody, &mjResp)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		var retryAfter time.Duration
		if resp.StatusCode == http.StatusTooManyRequests {
			retryAfter = parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		}
		errMsg := extractMailjetError(mjResp, respBody)
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: resp.StatusCode,
			Retryable:  retryable,
			RetryAfter: retryAfter,
			Err:        fmt.Errorf("mailjet api error: %s", errMsg),
		}
	}

	if len(mjResp.Messages) == 0 || !strings.EqualFold(mjResp.Messages[0].Status, "success") {
		errMsg := extractMailjetError(mjResp, respBody)
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: resp.StatusCode,
			Retryable:  false,
			Err:        fmt.Errorf("mailjet message rejected: %s", errMsg),
		}
	}

	var providerMsgID string
	if len(mjResp.Messages[0].To) > 0 {
		toRes := mjResp.Messages[0].To[0]
		if toRes.MessageUUID != "" {
			providerMsgID = toRes.MessageUUID
		} else if toRes.MessageID != 0 {
			providerMsgID = strconv.FormatInt(toRes.MessageID, 10)
		}
	}

	return domain.SendResult{
		NotificationID:    msg.NotificationID,
		Channel:           domain.ChannelEmail,
		Provider:          s.Name(),
		ProviderMessageID: providerMsgID,
		Status:            domain.StatusSent,
		UpdatedAt:         time.Now().UTC(),
	}, nil
}

// MaxBatchSize returns Mailjet v3.1's native maximum (50 messages per HTTP call).
func (s *MailjetSender) MaxBatchSize() int { return 50 }

// SendBatch dispatches up to 50 emails in a single Mailjet POST /v3.1/send request.
func (s *MailjetSender) SendBatch(ctx context.Context, msgs []domain.RenderedMessage) ([]domain.SendResult, []error) {
	results := make([]domain.SendResult, len(msgs))
	errs := make([]error, len(msgs))
	if len(msgs) == 0 {
		return results, errs
	}
	if len(msgs) == 1 {
		results[0], errs[0] = s.Send(ctx, msgs[0])
		return results, errs
	}

	failAll := func(err error) ([]domain.SendResult, []error) {
		for i := range errs {
			errs[i] = err
		}
		return results, errs
	}

	mjMsgs := make([]mailjetMessage, len(msgs))
	for i, msg := range msgs {
		m := mailjetMessage{
			From: mailjetAddress{
				Email: firstNonEmpty(msg.From, s.cfg.DefaultFrom),
				Name:  firstNonEmpty(msg.FromName, s.cfg.DefaultName),
			},
			To:       []mailjetAddress{{Email: msg.Recipient.Email, Name: msg.Recipient.Name}},
			Subject:  msg.Subject,
			TextPart: msg.BodyText,
			HTMLPart: msg.BodyHTML,
			CustomID: msg.NotificationID,
			Headers:  msg.Headers,
		}
		for _, cc := range msg.Recipient.CC {
			if strings.TrimSpace(cc) != "" {
				m.Cc = append(m.Cc, mailjetAddress{Email: strings.TrimSpace(cc)})
			}
		}
		for _, bcc := range msg.Recipient.BCC {
			if strings.TrimSpace(bcc) != "" {
				m.Bcc = append(m.Bcc, mailjetAddress{Email: strings.TrimSpace(bcc)})
			}
		}
		if strings.TrimSpace(msg.Recipient.ReplyTo) != "" {
			m.ReplyTo = &mailjetAddress{Email: strings.TrimSpace(msg.Recipient.ReplyTo)}
		}
		mjMsgs[i] = m
	}

	body, err := json.Marshal(mailjetSendRequest{Messages: mjMsgs})
	if err != nil {
		return failAll(&domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("marshal batch request: %w", err),
		})
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.BaseURL+"/v3.1/send", bytes.NewReader(body))
	if err != nil {
		return failAll(&domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       fmt.Errorf("build batch request: %w", err),
		})
	}
	req.SetBasicAuth(s.cfg.APIKey, s.cfg.SecretKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return failAll(&domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: true,
			Err:       fmt.Errorf("batch http call failed: %w", err),
		})
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return failAll(&domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: resp.StatusCode,
			Retryable:  true,
			Err:        fmt.Errorf("read batch response: %w", err),
		})
	}

	var mjResp mailjetSendResponse
	_ = json.Unmarshal(respBody, &mjResp)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		var retryAfter time.Duration
		if resp.StatusCode == http.StatusTooManyRequests {
			retryAfter = parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		}
		return failAll(&domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: resp.StatusCode,
			Retryable:  retryable,
			RetryAfter: retryAfter,
			Err:        fmt.Errorf("mailjet batch api error: %s", extractMailjetError(mjResp, respBody)),
		})
	}

	now := time.Now().UTC()
	for i := range msgs {
		if i >= len(mjResp.Messages) {
			errs[i] = &domain.DeliveryError{
				Provider:   s.Name(),
				StatusCode: resp.StatusCode,
				Retryable:  true,
				Err:        fmt.Errorf("mailjet batch missing response item %d", i),
			}
			continue
		}
		mRes := mjResp.Messages[i]
		if !strings.EqualFold(mRes.Status, "success") {
			errMsg := "message rejected"
			if len(mRes.Errors) > 0 {
				errMsg = fmt.Sprintf("[%s] %s", mRes.Errors[0].ErrorCode, mRes.Errors[0].ErrorMessage)
			}
			errs[i] = &domain.DeliveryError{
				Provider:   s.Name(),
				StatusCode: resp.StatusCode,
				Retryable:  false,
				Err:        fmt.Errorf("mailjet batch item failed: %s", errMsg),
			}
			continue
		}
		var providerMsgID string
		if len(mRes.To) > 0 {
			if mRes.To[0].MessageUUID != "" {
				providerMsgID = mRes.To[0].MessageUUID
			} else if mRes.To[0].MessageID != 0 {
				providerMsgID = strconv.FormatInt(mRes.To[0].MessageID, 10)
			}
		}
		results[i] = domain.SendResult{
			NotificationID:    msgs[i].NotificationID,
			Channel:           domain.ChannelEmail,
			Provider:          s.Name(),
			ProviderMessageID: providerMsgID,
			Status:            domain.StatusSent,
			UpdatedAt:         now,
		}
	}
	return results, errs
}

func extractMailjetError(resp mailjetSendResponse, raw []byte) string {
	if len(resp.Messages) > 0 && len(resp.Messages[0].Errors) > 0 {
		e := resp.Messages[0].Errors[0]
		if e.ErrorCode != "" {
			return fmt.Sprintf("[%s] %s", e.ErrorCode, e.ErrorMessage)
		}
		if e.ErrorMessage != "" {
			return e.ErrorMessage
		}
	}
	if resp.ErrorMessage != "" {
		return resp.ErrorMessage
	}
	return strings.TrimSpace(string(raw))
}
