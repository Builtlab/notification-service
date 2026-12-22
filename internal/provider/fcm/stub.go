package fcm

import (
	"context"
	"fmt"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// StubSender is a placeholder extension point for Firebase Cloud Messaging (FCM).
// Replace with a real firebase.google.com/go/v4/messaging implementation when enabling push notifications.
type StubSender struct{}

func NewStubSender() *StubSender { return &StubSender{} }

func (s *StubSender) Channel() domain.Channel { return domain.ChannelFCM }
func (s *StubSender) Name() string            { return "fcm_stub" }

func (s *StubSender) Send(_ context.Context, _ domain.RenderedMessage) (domain.SendResult, error) {
	return domain.SendResult{}, &domain.DeliveryError{
		Provider:  s.Name(),
		Retryable: false,
		Err:       fmt.Errorf("%w: fcm sender is not yet implemented", domain.ErrProviderNotConfigured),
	}
}
