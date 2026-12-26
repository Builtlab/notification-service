package channel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// FallbackSender tries multiple channel.Sender providers in priority order,
// automatically failing over to the next provider when an upstream returns an error
// (e.g. 429 rate/quota limit, 5xx outage, or network error).
type FallbackSender struct {
	channel domain.Channel
	senders []Sender
	name    string
	log     *slog.Logger
}

// NewFallbackSender composes an ordered failover chain of senders for the same channel.
// If only one sender is provided, it is returned directly without wrapper overhead.
func NewFallbackSender(senders []Sender, log *slog.Logger) Sender {
	filtered := make([]Sender, 0, len(senders))
	for _, s := range senders {
		if s != nil {
			filtered = append(filtered, s)
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	if len(filtered) == 1 {
		return filtered[0]
	}
	if log == nil {
		log = slog.Default()
	}
	names := make([]string, len(filtered))
	for i, s := range filtered {
		names[i] = s.Name()
	}
	return &FallbackSender{
		channel: filtered[0].Channel(),
		senders: filtered,
		name:    fmt.Sprintf("fallback(%s)", strings.Join(names, ",")),
		log:     log,
	}
}

func (f *FallbackSender) Channel() domain.Channel { return f.channel }
func (f *FallbackSender) Name() string            { return f.name }

// Send attempts delivery through each configured provider in order until one succeeds.
func (f *FallbackSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	var (
		lastErr       error
		anyRetryable  bool
		maxStatusCode int
		minRetryAfter time.Duration
		allErrors     []string
	)

	for i, sender := range f.senders {
		if ctx.Err() != nil {
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:  sender.Name(),
				Retryable: true,
				Err:       ctx.Err(),
			}
		}

		res, err := sender.Send(ctx, msg)
		if err == nil {
			if res.Provider == "" {
				res.Provider = sender.Name()
			}
			return res, nil
		}

		lastErr = err
		allErrors = append(allErrors, fmt.Sprintf("%s: %v", sender.Name(), err))
		if domain.IsRetryable(err) {
			anyRetryable = true
		}
		var de *domain.DeliveryError
		if errors.As(err, &de) {
			if de.StatusCode > maxStatusCode {
				maxStatusCode = de.StatusCode
			}
			if d, ok := domain.RateLimitRetryAfter(err); ok {
				if minRetryAfter == 0 || d < minRetryAfter {
					minRetryAfter = d
				}
			}
		}

		if i < len(f.senders)-1 {
			f.log.Warn("provider failed, falling back to next provider",
				"notification_id", msg.NotificationID,
				"channel", f.channel,
				"failed_provider", sender.Name(),
				"next_provider", f.senders[i+1].Name(),
				"error", err,
			)
		}
	}

	// All providers failed: preserve retryable/429 classification so River can retry or snooze.
	if minRetryAfter > 0 {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   f.name,
			StatusCode: 429,
			Retryable:  true,
			RetryAfter: minRetryAfter,
			Err:        fmt.Errorf("all providers failed (%s)", strings.Join(allErrors, " | ")),
		}
	}
	if anyRetryable {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   f.name,
			StatusCode: maxStatusCode,
			Retryable:  true,
			Err:        fmt.Errorf("all providers failed (%s)", strings.Join(allErrors, " | ")),
		}
	}
	return domain.SendResult{}, lastErr
}
