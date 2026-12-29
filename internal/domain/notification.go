package domain

import (
	"fmt"
	"net/mail"
	"strings"
	"time"
)

// Channel represents a notification delivery channel.
type Channel string

const (
	ChannelEmail Channel = "email"
	ChannelFCM   Channel = "fcm"
	ChannelSMS   Channel = "sms"
)

// IsValid checks whether the channel is a known channel type.
func (c Channel) IsValid() bool {
	switch c {
	case ChannelEmail, ChannelFCM, ChannelSMS:
		return true
	default:
		return false
	}
}

// Status represents the lifecycle state of a notification.
type Status string

const (
	StatusQueued    Status = "queued"
	StatusSending   Status = "sending"
	StatusSent      Status = "sent"
	StatusDelivered Status = "delivered"
	StatusBounced   Status = "bounced"
	StatusFailed    Status = "failed"
)

// Recipient holds channel-specific addressing fields.
type Recipient struct {
	Email       string   `json:"email,omitempty"`
	Name        string   `json:"name,omitempty"`
	CC          []string `json:"cc,omitempty"`
	BCC         []string `json:"bcc,omitempty"`
	ReplyTo     string   `json:"reply_to,omitempty"`
	DeviceToken string   `json:"device_token,omitempty"` // FCM
	Phone       string   `json:"phone,omitempty"`        // SMS (E.164)
}

// Notification is the transport-agnostic command accepted via HTTP or a message broker (RabbitMQ/Kafka).
type Notification struct {
	ID             string            `json:"id,omitempty"`
	TraceID        string            `json:"trace_id,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	AppID          string            `json:"app_id,omitempty"`
	Channel        Channel           `json:"channel"`
	Recipient      Recipient         `json:"recipient"`
	Template       string            `json:"template,omitempty"`
	Locale         string            `json:"locale,omitempty"`
	Data           map[string]any    `json:"data,omitempty"`
	Subject        string            `json:"subject,omitempty"`
	BodyText       string            `json:"body_text,omitempty"`
	BodyHTML       string            `json:"body_html,omitempty"`
	From           string            `json:"from,omitempty"`
	FromName       string            `json:"from_name,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	Async          bool              `json:"async,omitempty"`
	ScheduledAt    *time.Time        `json:"scheduled_at,omitempty"`
	CreatedAt      time.Time         `json:"created_at,omitempty"`
}

// RenderedMessage is the fully resolved payload passed to a channel Sender.
type RenderedMessage struct {
	NotificationID string
	AppID          string
	Channel        Channel
	From           string
	FromName       string
	Recipient      Recipient
	Subject        string
	BodyText       string
	BodyHTML       string
	Headers        map[string]string
	Metadata       map[string]string
}

// SendResult captures the outcome of a notification dispatch.
type SendResult struct {
	NotificationID    string     `json:"notification_id"`
	Channel           Channel    `json:"channel"`
	Provider          string     `json:"provider,omitempty"`
	ProviderMessageID string     `json:"provider_message_id,omitempty"`
	Status            Status     `json:"status"`
	DeliveryEvent     string     `json:"delivery_event,omitempty"`
	DeliveredAt       *time.Time `json:"delivered_at,omitempty"`
	Attempts          int        `json:"attempts"`
	Error             string     `json:"error,omitempty"`
	IdempotentReplay  bool       `json:"idempotent_replay,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

// Validate checks channel, recipient, and content invariants.
func (n Notification) Validate() error {
	if !n.Channel.IsValid() {
		return fmt.Errorf("%w: %q", ErrUnsupportedChannel, n.Channel)
	}

	switch n.Channel {
	case ChannelEmail:
		if strings.TrimSpace(n.Recipient.Email) == "" {
			return fmt.Errorf("%w: recipient.email is required for email channel", ErrInvalidInput)
		}
		if _, err := mail.ParseAddress(n.Recipient.Email); err != nil {
			return fmt.Errorf("%w: invalid recipient.email %q", ErrInvalidInput, n.Recipient.Email)
		}
		for _, addr := range n.Recipient.CC {
			if _, err := mail.ParseAddress(addr); err != nil {
				return fmt.Errorf("%w: invalid recipient.cc %q", ErrInvalidInput, addr)
			}
		}
		for _, addr := range n.Recipient.BCC {
			if _, err := mail.ParseAddress(addr); err != nil {
				return fmt.Errorf("%w: invalid recipient.bcc %q", ErrInvalidInput, addr)
			}
		}
		if n.Recipient.ReplyTo != "" {
			if _, err := mail.ParseAddress(n.Recipient.ReplyTo); err != nil {
				return fmt.Errorf("%w: invalid recipient.reply_to %q", ErrInvalidInput, n.Recipient.ReplyTo)
			}
		}
	case ChannelFCM:
		if strings.TrimSpace(n.Recipient.DeviceToken) == "" {
			return fmt.Errorf("%w: recipient.device_token is required for fcm channel", ErrInvalidInput)
		}
	case ChannelSMS:
		if strings.TrimSpace(n.Recipient.Phone) == "" {
			return fmt.Errorf("%w: recipient.phone is required for sms channel", ErrInvalidInput)
		}
	}

	hasTemplate := strings.TrimSpace(n.Template) != ""
	hasRawBody := strings.TrimSpace(n.BodyText) != "" || strings.TrimSpace(n.BodyHTML) != ""
	if !hasTemplate && !hasRawBody {
		return fmt.Errorf("%w: either template or body_text/body_html is required", ErrInvalidInput)
	}
	if n.Channel == ChannelEmail && !hasTemplate && strings.TrimSpace(n.Subject) == "" {
		return fmt.Errorf("%w: subject is required for raw email notifications", ErrInvalidInput)
	}

	return nil
}
