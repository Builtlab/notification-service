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
	storeNegativeCacheTTL     = 15 * time.Second
)

// FallbackOptions configures FallbackSender circuit-breaker behavior.
type FallbackOptions struct {
	// QuotaCooldown is used when LockDailyQuotaUntilMidnight is false.
	QuotaCooldown time.Duration
	// LockDailyQuotaUntilMidnight locks providers that hit daily_quota_exceeded until
	// 00:05 UTC the next day instead of a short fixed duration.
	LockDailyQuotaUntilMidnight bool
	// CooldownStore optionally persists cooldowns (e.g. Redis) across reloads & restarts.
	CooldownStore CooldownStore
	Logger        *slog.Logger
}

// FallbackSender tries multiple channel.Sender providers in priority order,
// with a built-in per-provider circuit breaker / cooldown so providers that have
// exhausted their daily quota (429 daily_quota_exceeded) or are restricted (535/401/403)
// are skipped in 0ms instead of burning RTT on every job.
type FallbackSender struct {
	channel domain.Channel
	senders []Sender
	name    string
	log     *slog.Logger

	mu                  sync.RWMutex
	cooldownUntil       map[string]time.Time
	storeCheckedAt      map[string]time.Time
	consecutive5xx      map[string]int
	quotaCooldown       time.Duration
	lockUntilMidnight   bool
	cooldownStore       CooldownStore
	nowFn               func() time.Time
}

// NewFallbackSender composes an ordered failover chain of senders for the same channel.
// If only one sender is provided, it is returned directly without wrapper overhead.
func NewFallbackSender(senders []Sender, log *slog.Logger) Sender {
	return NewFallbackSenderWithCooldown(senders, defaultQuotaCooldown, log)
}

// NewFallbackSenderWithCooldown configures a custom daily-quota cooldown duration.
func NewFallbackSenderWithCooldown(senders []Sender, quotaCooldown time.Duration, log *slog.Logger) Sender {
	return NewFallbackSenderWithOptions(senders, FallbackOptions{
		QuotaCooldown: quotaCooldown,
		Logger:        log,
	})
}

// NewFallbackSenderWithOptions composes an ordered failover chain with persistent circuit-breaker support.
func NewFallbackSenderWithOptions(senders []Sender, opts FallbackOptions) Sender {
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
	quotaCooldown := opts.QuotaCooldown
	if quotaCooldown <= 0 {
		quotaCooldown = defaultQuotaCooldown
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	names := make([]string, len(filtered))
	for i, s := range filtered {
		names[i] = s.Name()
	}
	return &FallbackSender{
		channel:           filtered[0].Channel(),
		senders:           filtered,
		name:              fmt.Sprintf("fallback(%s)", strings.Join(names, ",")),
		log:               log,
		cooldownUntil:     make(map[string]time.Time),
		storeCheckedAt:    make(map[string]time.Time),
		consecutive5xx:    make(map[string]int),
		quotaCooldown:     quotaCooldown,
		lockUntilMidnight: opts.LockDailyQuotaUntilMidnight,
		cooldownStore:     opts.CooldownStore,
		nowFn:             time.Now,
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

func (f *FallbackSender) isInCooldown(ctx context.Context, provider string) (time.Time, bool) {
	now := f.now()
	f.mu.RLock()
	until, ok := f.cooldownUntil[provider]
	checkedAt := f.storeCheckedAt[provider]
	f.mu.RUnlock()

	if ok && now.Before(until) {
		return until, true
	}

	if f.cooldownStore != nil && (checkedAt.IsZero() || now.Sub(checkedAt) >= storeNegativeCacheTTL) {
		if cd, active := f.cooldownStore.GetCooldown(ctx, provider); active && now.Before(cd.Until) {
			f.mu.Lock()
			f.cooldownUntil[provider] = cd.Until
			f.storeCheckedAt[provider] = now
			f.mu.Unlock()
			return cd.Until, true
		}
		f.mu.Lock()
		delete(f.cooldownUntil, provider)
		f.storeCheckedAt[provider] = now
		f.mu.Unlock()
	}
	return time.Time{}, false
}

func (f *FallbackSender) recordSuccess(ctx context.Context, provider string) {
	f.mu.Lock()
	_, hadLocal := f.cooldownUntil[provider]
	delete(f.cooldownUntil, provider)
	delete(f.consecutive5xx, provider)
	f.storeCheckedAt[provider] = f.now()
	f.mu.Unlock()
	if hadLocal && f.cooldownStore != nil {
		_ = f.cooldownStore.ClearCooldown(ctx, provider)
	}
}

func (f *FallbackSender) recordFailure(ctx context.Context, provider string, err error) {
	if err == nil {
		return
	}
	now := f.now()
	var (
		until    time.Time
		cooldown time.Duration
		reason   string
	)

	var de *domain.DeliveryError
	hasDE := errors.As(err, &de)
	errLower := strings.ToLower(err.Error())

	switch {
	case hasDE && de.StatusCode == http.StatusTooManyRequests && isQuotaExceededMessage(errLower):
		if f.lockUntilMidnight {
			until = NextUTCMidnight(now)
			cooldown = until.Sub(now)
		} else {
			cooldown = f.quotaCooldown
			until = now.Add(cooldown)
		}
		reason = "daily_quota_exceeded"
	case hasDE && (de.StatusCode == 535 || de.StatusCode == http.StatusUnauthorized || de.StatusCode == http.StatusForbidden):
		cooldown = defaultAuthCooldown
		until = now.Add(cooldown)
		reason = fmt.Sprintf("auth_or_restricted_%d", de.StatusCode)
	case hasDE && de.StatusCode >= 500:
		f.mu.Lock()
		f.consecutive5xx[provider]++
		cnt := f.consecutive5xx[provider]
		if cnt >= defaultServerErrThreshold {
			until = now.Add(defaultServerErrCooldown)
			f.cooldownUntil[provider] = until
			f.storeCheckedAt[provider] = now
			f.consecutive5xx[provider] = 0
			f.mu.Unlock()
			if f.cooldownStore != nil {
				_ = f.cooldownStore.SetCooldown(ctx, provider, until, "consecutive_5xx")
			}
			f.log.Warn("provider circuit opened after consecutive 5xx errors",
				"provider", provider,
				"cooldown", defaultServerErrCooldown.String(),
				"until", until.UTC().Format(time.RFC3339),
				"error", err,
			)
			return
		}
		f.mu.Unlock()
		return
	default:
		return
	}

	f.mu.Lock()
	f.cooldownUntil[provider] = until
	f.storeCheckedAt[provider] = now
	f.mu.Unlock()
	if f.cooldownStore != nil {
		_ = f.cooldownStore.SetCooldown(ctx, provider, until, reason)
	}
	f.log.Warn("provider placed in circuit-breaker cooldown",
		"provider", provider,
		"reason", reason,
		"cooldown", cooldown.Round(time.Second).String(),
		"until", until.UTC().Format(time.RFC3339),
	)
}

func isProviderExcluded(metadata map[string]string, provider string) bool {
	if len(metadata) == 0 {
		return false
	}
	raw := strings.TrimSpace(metadata["exclude_providers"])
	if raw == "" {
		return false
	}
	target := strings.ToLower(strings.TrimSpace(provider))
	for _, part := range strings.Split(raw, ",") {
		if strings.ToLower(strings.TrimSpace(part)) == target {
			return true
		}
	}
	return false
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

		if isProviderExcluded(msg.Metadata, sender.Name()) {
			allErrors = append(allErrors, fmt.Sprintf("%s: excluded by metadata", sender.Name()))
			continue
		}

		if until, cooled := f.isInCooldown(ctx, sender.Name()); cooled {
			allErrors = append(allErrors, fmt.Sprintf("%s: circuit open until %s", sender.Name(), until.UTC().Format(time.RFC3339)))
			continue
		}

		attempted++
		res, err := sender.Send(ctx, msg)
		if err == nil {
			f.recordSuccess(ctx, sender.Name())
			if res.Provider == "" {
				res.Provider = sender.Name()
			}
			return res, nil
		}

		f.recordFailure(ctx, sender.Name(), err)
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
		if _, cooled := f.isInCooldown(ctx, s.Name()); cooled {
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
				f.recordSuccess(ctx, batchPrimary.Name())
				results[start+i] = subRes[i]
				if results[start+i].Provider == "" {
					results[start+i].Provider = batchPrimary.Name()
				}
			}
		}
		if allFailed && len(subErr) > 0 && subErr[0] != nil {
			f.recordFailure(ctx, batchPrimary.Name(), subErr[0])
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
