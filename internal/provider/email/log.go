package email

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// LogSender is a development/dry-run email sender that logs emails instead of sending them.
type LogSender struct {
	log         *slog.Logger
	defaultFrom string
}

func NewLogSender(log *slog.Logger, defaultFrom string) *LogSender {
	return &LogSender{
		log:         log,
		defaultFrom: defaultFrom,
	}
}

func (s *LogSender) Channel() domain.Channel { return domain.ChannelEmail }
func (s *LogSender) Name() string            { return "log" }

func (s *LogSender) Send(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	from := firstNonEmpty(msg.From, s.defaultFrom)
	msgID := fmt.Sprintf("log-%s", msg.NotificationID)

	s.log.Info("dry-run email delivered",
		"notification_id", msg.NotificationID,
		"app_id", msg.AppID,
		"from", from,
		"to", msg.Recipient.Email,
		"subject", msg.Subject,
		"has_html", msg.BodyHTML != "",
		"has_text", msg.BodyText != "",
	)

	return domain.SendResult{
		NotificationID:    msg.NotificationID,
		Channel:           domain.ChannelEmail,
		Provider:          s.Name(),
		ProviderMessageID: msgID,
		Status:            domain.StatusSent,
		UpdatedAt:         time.Now().UTC(),
	}, nil
}
