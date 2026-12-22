package service

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/template"
	"github.com/QuDaMyker/notification-service/internal/transport/broker"
)

type fakeSender struct {
	ch        domain.Channel
	failTimes int32
	retryable bool
	calls     atomic.Int32
}

func (f *fakeSender) Channel() domain.Channel { return f.ch }
func (f *fakeSender) Name() string            { return "fake" }

func (f *fakeSender) Send(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	n := f.calls.Add(1)
	if n <= f.failTimes {
		return domain.SendResult{}, &domain.DeliveryError{
			Provider:  "fake",
			Retryable: f.retryable,
			Err:       errors.New("simulated error"),
		}
	}
	return domain.SendResult{
		NotificationID:    msg.NotificationID,
		Channel:           f.ch,
		Provider:          "fake",
		ProviderMessageID: "fake-msg-id",
		Status:            domain.StatusSent,
		UpdatedAt:         time.Now().UTC(),
	}, nil
}

func newTestEngine(t *testing.T) *template.Engine {
	t.Helper()
	e, err := template.NewEngine("")
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return e
}

func TestDispatcher_RetryThenSucceed(t *testing.T) {
	reg := channel.NewRegistry()
	sender := &fakeSender{ch: domain.ChannelEmail, failTimes: 2, retryable: true}
	reg.Register(sender)

	d := NewDispatcher(reg, newTestEngine(t), nil, NewMemoryStore(time.Minute), RetryPolicy{
		MaxAttempts:    3,
		InitialBackoff: 5 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
	}, nil)

	res, err := d.Send(context.Background(), domain.Notification{
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "user@example.com"},
		Template:  "otp",
		Data:      map[string]any{"AppName": "NutriFit", "Code": "123456", "ExpiresIn": "5m"},
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if res.Status != domain.StatusSent || res.Attempts != 3 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if got := sender.calls.Load(); got != 3 {
		t.Fatalf("expected 3 attempts, got %d", got)
	}
}

func TestDispatcher_PermanentErrorNoRetry(t *testing.T) {
	reg := channel.NewRegistry()
	sender := &fakeSender{ch: domain.ChannelEmail, failTimes: 5, retryable: false}
	reg.Register(sender)

	d := NewDispatcher(reg, newTestEngine(t), nil, NewMemoryStore(time.Minute), RetryPolicy{
		MaxAttempts:    3,
		InitialBackoff: 5 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
	}, nil)

	res, err := d.Send(context.Background(), domain.Notification{
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "user@example.com"},
		Subject:   "Hi",
		BodyText:  "Test",
	})
	if err == nil {
		t.Fatalf("expected error")
	}
	if res.Status != domain.StatusFailed {
		t.Fatalf("expected StatusFailed, got %s", res.Status)
	}
	if got := sender.calls.Load(); got != 1 {
		t.Fatalf("expected 1 attempt for non-retryable error, got %d", got)
	}
}

func TestDispatcher_Idempotency(t *testing.T) {
	reg := channel.NewRegistry()
	sender := &fakeSender{ch: domain.ChannelEmail}
	reg.Register(sender)

	d := NewDispatcher(reg, newTestEngine(t), nil, NewMemoryStore(time.Minute), RetryPolicy{MaxAttempts: 1}, nil)

	n := domain.Notification{
		IdempotencyKey: "order-123-welcome",
		Channel:        domain.ChannelEmail,
		Recipient:      domain.Recipient{Email: "user@example.com"},
		Subject:        "Order Confirmed",
		BodyText:       "Thanks!",
	}

	first, err := d.Send(context.Background(), n)
	if err != nil {
		t.Fatalf("first Send() error = %v", err)
	}
	second, err := d.Send(context.Background(), n)
	if err != nil {
		t.Fatalf("second Send() error = %v", err)
	}

	if first.NotificationID != second.NotificationID {
		t.Fatalf("idempotency mismatch: %s vs %s", first.NotificationID, second.NotificationID)
	}
	if got := sender.calls.Load(); got != 1 {
		t.Fatalf("expected sender called once, got %d", got)
	}
}

func TestDispatcher_AsyncBrokerDelivery(t *testing.T) {
	reg := channel.NewRegistry()
	sender := &fakeSender{ch: domain.ChannelEmail}
	reg.Register(sender)

	memBroker := broker.NewMemoryBroker(2, 16, nil)
	d := NewDispatcher(reg, newTestEngine(t), memBroker, NewMemoryStore(time.Minute), RetryPolicy{MaxAttempts: 2}, nil)

	ctx := context.Background()
	if err := memBroker.Start(ctx, d.Process); err != nil {
		t.Fatalf("Start broker: %v", err)
	}

	queued, err := d.Send(ctx, domain.Notification{
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "async@example.com"},
		Template:  "welcome",
		Data:      map[string]any{"AppName": "Pazlo", "Name": "Danh"},
		Async:     true,
	})
	if err != nil {
		t.Fatalf("async Send() error = %v", err)
	}
	if queued.Status != domain.StatusQueued {
		t.Fatalf("expected StatusQueued, got %s", queued.Status)
	}

	// Close drains all queued messages before returning.
	if err := memBroker.Close(); err != nil {
		t.Fatalf("Close broker: %v", err)
	}

	status, err := d.GetStatus(ctx, queued.NotificationID)
	if err != nil {
		t.Fatalf("GetStatus() error = %v", err)
	}
	if status.Status != domain.StatusSent {
		t.Fatalf("expected StatusSent after drain, got %s", status.Status)
	}
}
