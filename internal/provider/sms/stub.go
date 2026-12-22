package sms

import (
	"context"
	"fmt"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// StubSender is a placeholder extension point for SMS delivery (Twilio, Vonage, eSMS, etc.).
type StubSender struct{}

func NewStubSender() *StubSender { return &StubSender{} }

func (s *StubSender) Channel() domain.Channel { return domain.ChannelSMS }
func (s *StubSender) Name() string            { return "sms_stub" }

func (s *StubSender) Send(_ context.Context, _ domain.RenderedMessage) (domain.SendResult, error) {
	return domain.SendResult{}, &domain.DeliveryError{
		Provider:  s.Name(),
		Retryable: false,
		Err:       fmt.Errorf("%w: sms sender is not yet implemented", domain.ErrProviderNotConfigured),
	}
}
