package channel

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

type stubSender struct {
	name string
	fn   func(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error)
}

func (s *stubSender) Channel() domain.Channel { return domain.ChannelEmail }
func (s *stubSender) Name() string            { return s.name }
func (s *stubSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	return s.fn(ctx, msg)
}

func TestFallbackSender_FailsOverToSecondary(t *testing.T) {
	primaryCalls := 0
	secondaryCalls := 0

	primary := &stubSender{
		name: "resend_api",
		fn: func(_ context.Context, _ domain.RenderedMessage) (domain.SendResult, error) {
			primaryCalls++
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:   "resend_api",
				StatusCode: http.StatusTooManyRequests,
				Retryable:  true,
				RetryAfter: 5 * time.Second,
				Err:        errors.New("daily quota exceeded"),
			}
		},
	}
	secondary := &stubSender{
		name: "mailjet_api",
		fn: func(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
			secondaryCalls++
			return domain.SendResult{
				NotificationID:    msg.NotificationID,
				Channel:           domain.ChannelEmail,
				Provider:          "mailjet_api",
				ProviderMessageID: "mj_ok_1",
				Status:            domain.StatusSent,
			}, nil
		},
	}

	fb := NewFallbackSender([]Sender{primary, secondary}, nil)
	if fb.Name() != "fallback(resend_api,mailjet_api)" {
		t.Fatalf("Name() = %q", fb.Name())
	}

	res, err := fb.Send(context.Background(), domain.RenderedMessage{NotificationID: "ntf_1"})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if primaryCalls != 1 || secondaryCalls != 1 {
		t.Fatalf("calls = (%d, %d), want (1, 1)", primaryCalls, secondaryCalls)
	}
	if res.Provider != "mailjet_api" || res.ProviderMessageID != "mj_ok_1" {
		t.Errorf("unexpected result: %+v", res)
	}
}

func TestFallbackSender_AllRateLimitedPreservesSnooze(t *testing.T) {
	p1 := &stubSender{
		name: "resend_api",
		fn: func(_ context.Context, _ domain.RenderedMessage) (domain.SendResult, error) {
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:   "resend_api",
				StatusCode: http.StatusTooManyRequests,
				Retryable:  true,
				RetryAfter: 10 * time.Second,
				Err:        errors.New("429 resend"),
			}
		},
	}
	p2 := &stubSender{
		name: "mailjet_api",
		fn: func(_ context.Context, _ domain.RenderedMessage) (domain.SendResult, error) {
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:   "mailjet_api",
				StatusCode: http.StatusTooManyRequests,
				Retryable:  true,
				RetryAfter: 4 * time.Second,
				Err:        errors.New("429 mailjet"),
			}
		},
	}

	fb := NewFallbackSender([]Sender{p1, p2}, nil)
	_, err := fb.Send(context.Background(), domain.RenderedMessage{NotificationID: "ntf_2"})
	d, ok := domain.RateLimitRetryAfter(err)
	if !ok || d != 4*time.Second {
		t.Fatalf("RateLimitRetryAfter() = (%v, %v), want (4s, true); err=%v", d, ok, err)
	}
}

func TestFallbackSender_CircuitBreakerSkipsQuotaExhaustedProvider(t *testing.T) {
	primaryCalls := 0
	secondaryCalls := 0

	primary := &stubSender{
		name: "resend_api",
		fn: func(_ context.Context, _ domain.RenderedMessage) (domain.SendResult, error) {
			primaryCalls++
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:   "resend_api",
				StatusCode: http.StatusTooManyRequests,
				Retryable:  true,
				Err:        errors.New("resend api error: [daily_quota_exceeded] You have reached your daily email sending quota."),
			}
		},
	}
	secondary := &stubSender{
		name: "mailjet_api",
		fn: func(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
			secondaryCalls++
			return domain.SendResult{
				NotificationID: msg.NotificationID,
				Channel:        domain.ChannelEmail,
				Provider:       "mailjet_api",
				Status:         domain.StatusSent,
			}, nil
		},
	}

	fb := NewFallbackSenderWithCooldown([]Sender{primary, secondary}, 10*time.Minute, nil)
	for i := 0; i < 5; i++ {
		res, err := fb.Send(context.Background(), domain.RenderedMessage{NotificationID: "ntf_cb"})
		if err != nil {
			t.Fatalf("Send #%d error = %v", i, err)
		}
		if res.Provider != "mailjet_api" {
			t.Fatalf("Send #%d provider = %q, want mailjet_api", i, res.Provider)
		}
	}
	if primaryCalls != 1 {
		t.Fatalf("primaryCalls = %d, want 1 (should be skipped in cooldown for remaining 4 sends)", primaryCalls)
	}
	if secondaryCalls != 5 {
		t.Fatalf("secondaryCalls = %d, want 5", secondaryCalls)
	}
}

func TestFallbackSender_DailyQuotaLocksUntilNextUTCMidnightAndSurvivesReload(t *testing.T) {
	store := NewMemoryCooldownStore()
	fixedNow := time.Date(2026, 12, 29, 7, 47, 0, 0, time.UTC)
	store.nowFn = func() time.Time { return fixedNow }

	primaryCalls := 0
	secondaryCalls := 0
	primary := &stubSender{
		name: "resend_api",
		fn: func(_ context.Context, _ domain.RenderedMessage) (domain.SendResult, error) {
			primaryCalls++
			return domain.SendResult{}, &domain.DeliveryError{
				Provider:   "resend_api",
				StatusCode: http.StatusTooManyRequests,
				Retryable:  true,
				Err:        errors.New("resend api error: [daily_quota_exceeded] You have reached your daily email sending quota."),
			}
		},
	}
	secondary := &stubSender{
		name: "mailrelay_api",
		fn: func(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
			secondaryCalls++
			return domain.SendResult{
				NotificationID: msg.NotificationID,
				Channel:        domain.ChannelEmail,
				Provider:       "mailrelay_api",
				Status:         domain.StatusSent,
			}, nil
		},
	}

	fb1 := NewFallbackSenderWithOptions([]Sender{primary, secondary}, FallbackOptions{
		LockDailyQuotaUntilMidnight: true,
		CooldownStore:               store,
	}).(*FallbackSender)
	fb1.nowFn = func() time.Time { return fixedNow }

	res, err := fb1.Send(context.Background(), domain.RenderedMessage{NotificationID: "ntf_m1"})
	if err != nil || res.Provider != "mailrelay_api" {
		t.Fatalf("first Send = (%+v, %v), want mailrelay_api", res, err)
	}

	cd, ok := store.GetCooldown(context.Background(), "resend_api")
	if !ok {
		t.Fatalf("expected resend_api cooldown persisted in store")
	}
	wantUntil := time.Date(2026, 12, 30, 0, 5, 0, 0, time.UTC)
	if !cd.Until.Equal(wantUntil) {
		t.Fatalf("cooldown until = %s, want %s", cd.Until, wantUntil)
	}

	// Simulate hot-reload / container restart 8.5 hours later (still same UTC day):
	// a brand-new FallbackSender sharing the CooldownStore must STILL skip resend_api.
	later := time.Date(2026, 12, 29, 16, 17, 0, 0, time.UTC)
	store.nowFn = func() time.Time { return later }
	fb2 := NewFallbackSenderWithOptions([]Sender{primary, secondary}, FallbackOptions{
		LockDailyQuotaUntilMidnight: true,
		CooldownStore:               store,
	}).(*FallbackSender)
	fb2.nowFn = func() time.Time { return later }

	res2, err := fb2.Send(context.Background(), domain.RenderedMessage{NotificationID: "ntf_m2"})
	if err != nil || res2.Provider != "mailrelay_api" {
		t.Fatalf("reloaded Send = (%+v, %v), want mailrelay_api", res2, err)
	}
	if primaryCalls != 1 {
		t.Fatalf("primaryCalls = %d, want 1 (reloaded sender must honor persisted midnight cooldown)", primaryCalls)
	}
	if secondaryCalls != 2 {
		t.Fatalf("secondaryCalls = %d, want 2", secondaryCalls)
	}
}

func TestFallbackSender_ExcludeProvidersMetadata(t *testing.T) {
	primaryCalls := 0
	primary := &stubSender{
		name: "resend_api",
		fn: func(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
			primaryCalls++
			return domain.SendResult{NotificationID: msg.NotificationID, Provider: "resend_api", Status: domain.StatusSent}, nil
		},
	}
	secondary := &stubSender{
		name: "mailrelay_api",
		fn: func(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
			return domain.SendResult{NotificationID: msg.NotificationID, Provider: "mailrelay_api", Status: domain.StatusSent}, nil
		},
	}

	fb := NewFallbackSender([]Sender{primary, secondary}, nil)
	res, err := fb.Send(context.Background(), domain.RenderedMessage{
		NotificationID: "ntf_excl",
		Metadata:       map[string]string{"exclude_providers": "resend_api"},
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if primaryCalls != 0 {
		t.Fatalf("primaryCalls = %d, want 0 (excluded)", primaryCalls)
	}
	if res.Provider != "mailrelay_api" {
		t.Fatalf("provider = %q, want mailrelay_api", res.Provider)
	}
}
