package channel

import (
	"context"
	"fmt"

	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/ratelimit"
)

// RateLimitedSender wraps any channel.Sender with an outbound token-bucket limiter
// to avoid triggering provider 429 rate limits during traffic spikes.
type RateLimitedSender struct {
	inner   Sender
	limiter *ratelimit.Limiter
}

// WrapWithRateLimit wraps inner with a limiter when rps > 0; otherwise returns inner unchanged.
func WrapWithRateLimit(inner Sender, rps float64, burst int) Sender {
	if rps <= 0 {
		return inner
	}
	return &RateLimitedSender{
		inner:   inner,
		limiter: ratelimit.New(rps, burst),
	}
}

func (s *RateLimitedSender) Channel() domain.Channel { return s.inner.Channel() }
func (s *RateLimitedSender) Name() string            { return s.inner.Name() }

func (s *RateLimitedSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	key := fmt.Sprintf("%s:%s", s.inner.Channel(), s.inner.Name())
	if err := s.limiter.Wait(ctx, key); err != nil {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  s.inner.Name(),
			Retryable: true,
			Err:       fmt.Errorf("outbound rate limiter wait canceled: %w", err),
		}
	}
	return s.inner.Send(ctx, msg)
}
