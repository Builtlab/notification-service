package channel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

const (
	defaultQuotaCooldown      = 30 * time.Minute
	defaultAuthCooldown       = 15 * time.Minute
	defaultServerErrCooldown  = 5 * time.Minute
	defaultServerErrThreshold = 5
)

// FallbackSender tries multiple channel.Sender providers in priority order,
// with a built-in per-provider circuit breaker / cooldown so providers that have
// exhausted their daily quota (429 daily_quota_exceeded) or are restricted (535/401/403)
// are skipped in 0ms instead of burning RTT on every job.
type FallbackSender struct {
	channel domain.Channel
	senders []Sender
	name    string
	log     *slog.Logger

	mu             sync.RWMutex
	cooldownUntil  map[string]time.Time
	consecutive5xx map[string]int
	quotaCooldown  time.Duration
	nowFn          func() time.Time
}

// NewFallbackSender composes an ordered failover chain of senders for the same channel.
// If only one sender is provided, it is returned directly without wrapper overhead.
func NewFallbackSender(senders []Sender, log *slog.Logger) Sender {
	return NewFallbackSenderWithCooldown(senders, defaultQuotaCooldown, log)
}

// NewFallbackSenderWithCooldown configures a custom daily-quota cooldown duration.
func NewFallbackSenderWithCooldown(senders []Sender, quotaCooldown time.Duration, log *slog.Logger) Sender {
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
	if quotaCooldown <= 0 {
		quotaCooldown = defaultQuotaCooldown
	}
	if log == nil {
		log = slog.Default()
	}
	names := make([]string, len(filtered))
	for i, s := range filtered {
		names[i] = s.Name()
	}
	return &FallbackSender{
		channel:        filtered[0].Channel(),
		senders:        filtered,
		name:           fmt.Sprintf("fallback(%s)", strings.Join(names, ",")),
		log:            log,
		cooldownUntil:  make(map[string]time.Time),
		consecutive5xx: make(map[string]int),
		quotaCooldown:  quotaCooldown,
		nowFn:          time.Now,
	}
}

func (f *FallbackSender) Channel() domain.Channel { return f.channel }
func (f *FallbackSender) Name() string            { return f.name }

func (f *FallbackSender) now() time.Time {
	if f.nowFn != nil {
		return f.nowFn()
	}
	return time.Now()
}

func (f *FallbackSender) isInCooldown(provider string) (time.Time, bool) {
	f.mu.RLock()
	until, ok := f.cooldownUntil[provider]
	f.mu.RUnlock()
	if !ok {
		return time.Time{}, false
	}
	if f.now().Before(until) {
		return until, true
	}
	return time.Time{}, false
}

func (f *FallbackSender) recordSuccess(provider string) {
	f.mu.Lock()
	delete(f.cooldownUntil, provider)
	delete(f.consecutive5xx, provider)
	f.mu.Unlock()
}

func (f *FallbackSender) recordFailure(provider string, err error) {
	if err == nil {
		return
	}
	var cooldown time.Duration
	var reason string

	var de *domain.DeliveryError
	hasDE := errors.As(err, &de)
	errLower := strings.ToLower(err.Error())

	switch {
	case hasDE && de.StatusCode == http.StatusTooManyRequests && isQuotaExceededMessage(errLower):
		cooldown = f.quotaCooldown
		reason = "daily_quota_exceeded"
	case hasDE && (de.StatusCode == 535 || de.StatusCode == http.StatusUnauthorized || de.StatusCode == http.StatusForbidden):
		cooldown = defaultAuthCooldown
		reason = fmt.Sprintf("auth_or_restricted_%d", de.StatusCode)
	case hasDE && de.StatusCode >= 500:
		f.mu.Lock()
		f.consecutive5xx[provider]++
		cnt := f.consecutive5xx[provider]
		if cnt >= defaultServerErrThreshold {
			f.cooldownUntil[provider] = f.now().Add(defaultServerErrCooldown)
			f.consecutive5xx[provider] = 0
			f.mu.Unlock()
			f.log.Warn("provider circuit opened after consecutive 5xx errors",
				"provider", provider,
				"cooldown", defaultServerErrCooldown.String(),
				"error", err,
			)
			return
		}
		f.mu.Unlock()
		return
	default:
		return
	}

	until := f.now().Add(cooldown)
	f.mu.Lock()
	f.cooldownUntil[provider] = until
	f.mu.Unlock()
	f.log.Warn("provider placed in circuit-breaker cooldown",
		"provider", provider,
		"reason", reason,
		"cooldown", cooldown.String(),
		"until", until.UTC().Format(time.RFC3339),
	)
}

func isQuotaExceededMessage(lower string) bool {
	return strings.Contains(lower, "daily_quota_exceeded") ||
		strings.Contains(lower, "daily sending limit") ||
		strings.Contains(lower, "temporary sending limit") ||
		strings.Contains(lower, "monthly_quota") ||
		strings.Contains(lower, "quota exceeded") ||
		strings.Contains(lower, "sending quota")
}

// Send attempts delivery through each active (non-cooled-down) provider in order.
func (f *FallbackSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	var (
		lastErr       error
		anyRetryable  bool
		maxStatusCode int
		minRetryAfter time.Duration
		allErrors     []string
		attempted     int
	)

	for i, sender := range f.senders {
		if ctx.Err() != nil {
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:  sender.Name(),
				Retryable: true,
				Err:       ctx.Err(),
			}
		}

		if until, cooled := f.isInCooldown(sender.Name()); cooled {
			allErrors = append(allErrors, fmt.Sprintf("%s: circuit open until %s", sender.Name(), until.UTC().Format(time.RFC3339)))
			continue
		}

		attempted++
		res, err := sender.Send(ctx, msg)
		if err == nil {
			f.recordSuccess(sender.Name())
			if res.Provider == "" {
				res.Provider = sender.Name()
			}
			return res, nil
		}

		f.recordFailure(sender.Name(), err)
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

	// All providers are currently in cooldown — return 429 retryable so River can snooze / next-day defer.
	if attempted == 0 {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   f.name,
			StatusCode: http.StatusTooManyRequests,
			Retryable:  true,
			RetryAfter: 10 * time.Second,
			Err:        fmt.Errorf("all providers in cooldown (%s)", strings.Join(allErrors, " | ")),
		}
	}

	if minRetryAfter > 0 {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:   f.name,
			StatusCode: http.StatusTooManyRequests,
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

func (f *FallbackSender) MaxBatchSize() int {
	maxSize := 1
	for _, s := range f.senders {
		if bs, ok := s.(BatchSender); ok && bs.MaxBatchSize() > maxSize {
			maxSize = bs.MaxBatchSize()
		}
	}
	return maxSize
}

// SendBatch dispatches a slice of messages using the highest-priority healthy BatchSender
// (chunked by its MaxBatchSize), falling back per-message for any failed items.
func (f *FallbackSender) SendBatch(ctx context.Context, msgs []domain.RenderedMessage) ([]domain.SendResult, []error) {
	results := make([]domain.SendResult, len(msgs))
	errs := make([]error, len(msgs))
	if len(msgs) == 0 {
		return results, errs
	}

	// Pick the first non-cooled-down sender that supports native batching.
	var batchPrimary BatchSender
	for _, s := range f.senders {
		if _, cooled := f.isInCooldown(s.Name()); cooled {
			continue
		}
		if bs, ok := s.(BatchSender); ok && bs.MaxBatchSize() > 1 {
			batchPrimary = bs
			break
		}
		// Highest-priority healthy sender does not support native batching -> fall back to per-message Send.
		break
	}

	if batchPrimary == nil {
		for i, m := range msgs {
			results[i], errs[i] = f.Send(ctx, m)
		}
		return results, errs
	}

	chunkSize := batchPrimary.MaxBatchSize()
	for start := 0; start < len(msgs); start += chunkSize {
		end := start + chunkSize
		if end > len(msgs) {
			end = len(msgs)
		}
		subRes, subErr := batchPrimary.SendBatch(ctx, msgs[start:end])
		allFailed := true
		for i := range subErr {
			if subErr[i] == nil {
				allFailed = false
				f.recordSuccess(batchPrimary.Name())
				results[start+i] = subRes[i]
				if results[start+i].Provider == "" {
					results[start+i].Provider = batchPrimary.Name()
				}
			}
		}
		if allFailed && len(subErr) > 0 && subErr[0] != nil {
			f.recordFailure(batchPrimary.Name(), subErr[0])
		}
		// Fail over any individual failed items through the full fallback chain.
		for i := range subErr {
			if subErr[i] != nil {
				results[start+i], errs[start+i] = f.Send(ctx, msgs[start+i])
			}
		}
	}
	return results, errs
}
