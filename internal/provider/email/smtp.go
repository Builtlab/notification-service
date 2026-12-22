package email

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/smtp"
	"net/textproto"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// SMTPConfig configures the SMTP email sender.
// For Cloudflare Email Service SMTP:
//   Host: smtp.mx.cloudflare.net, Port: 465, TLSMode: "implicit", Username: "api_token", Password: "<API_TOKEN>"
// For local Mailpit:
//   Host: localhost, Port: 1025, TLSMode: "none"
type SMTPConfig struct {
	Host        string
	Port        int
	Username    string
	Password    string
	TLSMode     string // implicit | starttls | none
	Timeout     time.Duration
	DefaultFrom string
	DefaultName string
}

// SMTPSender delivers emails via SMTP (implicit TLS, STARTTLS, or plain for local dev).
type SMTPSender struct {
	cfg SMTPConfig
}

func NewSMTPSender(cfg SMTPConfig) *SMTPSender {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.TLSMode == "" {
		cfg.TLSMode = "implicit"
	}
	return &SMTPSender{cfg: cfg}
}

func (s *SMTPSender) Channel() domain.Channel { return domain.ChannelEmail }
func (s *SMTPSender) Name() string            { return "smtp" }

// Send connects to the configured SMTP server and delivers a MIME email.
func (s *SMTPSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	fromAddr := firstNonEmpty(msg.From, s.cfg.DefaultFrom)
	fromHeader := formatAddress(fromAddr, firstNonEmpty(msg.FromName, s.cfg.DefaultName))

	rawMIME, messageID, err := buildMIMEMessage(fromHeader, msg)
	if err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.Name(),
			Retryable: false,
			Err:       err,
		}
	}

	recipients := make([]string, 0, 1+len(msg.Recipient.CC)+len(msg.Recipient.BCC))
	recipients = append(recipients, msg.Recipient.Email)
	recipients = append(recipients, msg.Recipient.CC...)
	recipients = append(recipients, msg.Recipient.BCC...)

	if err := s.deliver(ctx, fromAddr, recipients, rawMIME); err != nil {
		return domain.SendResult{}, s.classifyError(err)
	}

	return domain.SendResult{
		NotificationID:    msg.NotificationID,
		Channel:           domain.ChannelEmail,
		Provider:          s.Name(),
		ProviderMessageID: messageID,
		Status:            domain.StatusSent,
		UpdatedAt:         time.Now().UTC(),
	}, nil
}

func (s *SMTPSender) deliver(ctx context.Context, from string, recipients []string, raw []byte) error {
	addr := net.JoinHostPort(s.cfg.Host, fmt.Sprintf("%d", s.cfg.Port))
	dialer := &net.Dialer{Timeout: s.cfg.Timeout}
	tlsCfg := &tls.Config{
		ServerName: s.cfg.Host,
		MinVersion: tls.VersionTLS12,
	}

	var conn net.Conn
	var err error
	if s.cfg.TLSMode == "implicit" {
		tlsDialer := &tls.Dialer{NetDialer: dialer, Config: tlsCfg}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return fmt.Errorf("smtp dial %s: %w", addr, err)
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(s.cfg.Timeout))
	}

	client, err := smtp.NewClient(conn, s.cfg.Host)
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("smtp new client: %w", err)
	}
	defer func() { _ = client.Close() }()

	if s.cfg.TLSMode == "starttls" {
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err := client.StartTLS(tlsCfg); err != nil {
				return fmt.Errorf("smtp starttls: %w", err)
			}
		}
	}

	if s.cfg.Username != "" && s.cfg.Password != "" {
		auth := smtp.PlainAuth("", s.cfg.Username, s.cfg.Password, s.cfg.Host)
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("smtp auth: %w", err)
		}
	}

	if err := client.Mail(from); err != nil {
		return fmt.Errorf("smtp MAIL FROM: %w", err)
	}
	for _, rcpt := range recipients {
		if err := client.Rcpt(rcpt); err != nil {
			return fmt.Errorf("smtp RCPT TO %s: %w", rcpt, err)
		}
	}

	w, err := client.Data()
	if err != nil {
		return fmt.Errorf("smtp DATA: %w", err)
	}
	if _, err := w.Write(raw); err != nil {
		_ = w.Close()
		return fmt.Errorf("smtp write body: %w", err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("smtp close data: %w", err)
	}

	return client.Quit()
}

func (s *SMTPSender) classifyError(err error) *domain.DeliveryError {
	var protoErr *textproto.Error
	if errors.As(err, &protoErr) {
		// SMTP 4xx codes are transient; 5xx codes are permanent.
		return &domain.DeliveryError{
			Provider:   s.Name(),
			StatusCode: protoErr.Code,
			Retryable:  protoErr.Code >= 400 && protoErr.Code < 500,
			Err:        err,
		}
	}
	// Network/timeout errors are transient.
	return &domain.DeliveryError{
		Provider:  s.Name(),
		Retryable: true,
		Err:       err,
	}
}

func buildMIMEMessage(fromHeader string, msg domain.RenderedMessage) ([]byte, string, error) {
	boundary := randomHex(16)
	messageID := fmt.Sprintf("<%s@notification-service>", randomHex(12))

	var buf bytes.Buffer
	writeHeader := func(k, v string) {
		buf.WriteString(sanitizeHeader(k))
		buf.WriteString(": ")
		buf.WriteString(sanitizeHeader(v))
		buf.WriteString("\r\n")
	}

	writeHeader("From", fromHeader)
	writeHeader("To", msg.Recipient.Email)
	if len(msg.Recipient.CC) > 0 {
		writeHeader("Cc", strings.Join(msg.Recipient.CC, ", "))
	}
	if msg.Recipient.ReplyTo != "" {
		writeHeader("Reply-To", msg.Recipient.ReplyTo)
	}
	writeHeader("Subject", msg.Subject)
	writeHeader("Message-ID", messageID)
	writeHeader("Date", time.Now().UTC().Format(time.RFC1123Z))
	writeHeader("MIME-Version", "1.0")
	for k, v := range msg.Headers {
		writeHeader(k, v)
	}

	hasText := strings.TrimSpace(msg.BodyText) != ""
	hasHTML := strings.TrimSpace(msg.BodyHTML) != ""

	switch {
	case hasText && hasHTML:
		writeHeader("Content-Type", fmt.Sprintf("multipart/alternative; boundary=%q", boundary))
		buf.WriteString("\r\n")
		buf.WriteString("--" + boundary + "\r\n")
		buf.WriteString("Content-Type: text/plain; charset=UTF-8\r\n\r\n")
		buf.WriteString(msg.BodyText + "\r\n")
		buf.WriteString("--" + boundary + "\r\n")
		buf.WriteString("Content-Type: text/html; charset=UTF-8\r\n\r\n")
		buf.WriteString(msg.BodyHTML + "\r\n")
		buf.WriteString("--" + boundary + "--\r\n")
	case hasHTML:
		writeHeader("Content-Type", "text/html; charset=UTF-8")
		buf.WriteString("\r\n")
		buf.WriteString(msg.BodyHTML + "\r\n")
	default:
		writeHeader("Content-Type", "text/plain; charset=UTF-8")
		buf.WriteString("\r\n")
		buf.WriteString(msg.BodyText + "\r\n")
	}

	return buf.Bytes(), messageID, nil
}

// sanitizeHeader strips CR/LF characters to prevent SMTP header injection.
func sanitizeHeader(s string) string {
	r := strings.NewReplacer("\r", "", "\n", "")
	return r.Replace(strings.TrimSpace(s))
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
