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
