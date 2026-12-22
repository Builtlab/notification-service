package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/template"
	"github.com/QuDaMyker/notification-service/internal/transport/broker"
)

// RetryPolicy controls exponential backoff for retryable provider failures.
type RetryPolicy struct {
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

// Dispatcher orchestrates validation, idempotency, template rendering, async queuing, and retries.
// It is transport-agnostic and shared by HTTP handlers and future RabbitMQ/Kafka consumers.
type Dispatcher struct {
	registry  *channel.Registry
	templates *template.Engine
	publisher broker.Publisher
	store     Store
	retry     RetryPolicy
	log       *slog.Logger
}

// NewDispatcher constructs a Dispatcher.
func NewDispatcher(
	registry *channel.Registry,
	templates *template.Engine,
	publisher broker.Publisher,
	store Store,
	retry RetryPolicy,
	log *slog.Logger,
) *Dispatcher {
	if retry.MaxAttempts < 1 {
		retry.MaxAttempts = 3
	}
	if retry.InitialBackoff <= 0 {
		retry.InitialBackoff = 500 * time.Millisecond
	}
	if retry.MaxBackoff <= 0 {
		retry.MaxBackoff = 10 * time.Second
	}
	if store == nil {
		store = NewMemoryStore(24 * time.Hour)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Dispatcher{
		registry:  registry,
		templates: templates,
		publisher: publisher,
		store:     store,
		retry:     retry,
		log:       log,
	}
}

// Send handles an incoming notification command (from HTTP or another caller).
// If n.Async is true and a broker Publisher is configured, it validates, renders, enqueues,
// and returns immediately with StatusQueued.
func (d *Dispatcher) Send(ctx context.Context, n domain.Notification) (domain.SendResult, error) {
	if existing, ok := d.store.GetByIdempotencyKey(n.IdempotencyKey); ok {
		d.log.Info("returning cached idempotent notification result",
			"notification_id", existing.NotificationID,
			"idempotency_key", n.IdempotencyKey,
			"status", existing.Status,
		)
		return existing, nil
	}

	if err := n.Validate(); err != nil {
		return domain.SendResult{}, err
	}

	if _, err := d.registry.Get(n.Channel); err != nil {
		return domain.SendResult{}, err
	}

	if n.ID == "" {
		n.ID = newNotificationID()
	}
	if n.CreatedAt.IsZero() {
		n.CreatedAt = time.Now().UTC()
	}

	// Render template eagerly so callers get immediate template errors even in async mode.
	rendered, err := d.render(n)
	if err != nil {
		return domain.SendResult{}, err
	}

	if n.Async && d.publisher != nil {
		queued := domain.SendResult{
			NotificationID: n.ID,
			Channel:        n.Channel,
			Status:         domain.StatusQueued,
			CreatedAt:      n.CreatedAt,
			UpdatedAt:      time.Now().UTC(),
		}
		d.store.Save(queued, n.IdempotencyKey)

		if err := d.publisher.Publish(ctx, n); err != nil {
			queued.Status = domain.StatusFailed
			queued.Error = err.Error()
			queued.UpdatedAt = time.Now().UTC()
			d.store.Save(queued, n.IdempotencyKey)
			return queued, err
		}
		return queued, nil
	}

	return d.deliverWithRetry(ctx, n, rendered)
}

// Process is the broker.Handler entrypoint used by async workers (MemoryBroker, RabbitMQ, Kafka).
func (d *Dispatcher) Process(ctx context.Context, n domain.Notification) error {
	if err := n.Validate(); err != nil {
		return err
	}
	if n.ID == "" {
		n.ID = newNotificationID()
	}
	if n.CreatedAt.IsZero() {
		n.CreatedAt = time.Now().UTC()
	}

	rendered, err := d.render(n)
	if err != nil {
		now := time.Now().UTC()
		d.store.Save(domain.SendResult{
			NotificationID: n.ID,
			Channel:        n.Channel,
			Status:         domain.StatusFailed,
			Error:          err.Error(),
			CreatedAt:      n.CreatedAt,
			UpdatedAt:      now,
		}, n.IdempotencyKey)
		return err
	}

	_, err = d.deliverWithRetry(ctx, n, rendered)
	return err
}

// BatchItemResult captures per-notification outcome for batch endpoints.
type BatchItemResult struct {
	Index  int                `json:"index"`
	Result *domain.SendResult `json:"result,omitempty"`
	Error  string             `json:"error,omitempty"`
}

// SendBatch dispatches multiple notifications sequentially and collects individual results.
func (d *Dispatcher) SendBatch(ctx context.Context, items []domain.Notification) []BatchItemResult {
	results := make([]BatchItemResult, len(items))
	for i, item := range items {
		res, err := d.Send(ctx, item)
		if err != nil {
			results[i] = BatchItemResult{Index: i, Error: err.Error()}
			if res.NotificationID != "" {
				r := res
				results[i].Result = &r
			}
			continue
		}
		r := res
		results[i] = BatchItemResult{Index: i, Result: &r}
	}
	return results
}

// GetStatus returns the latest known delivery result for a notification ID.
func (d *Dispatcher) GetStatus(id string) (domain.SendResult, error) {
	res, ok := d.store.GetByID(id)
	if !ok {
		return domain.SendResult{}, domain.ErrNotificationNotFound
	}
	return res, nil
}

// ListTemplates exposes available templates from the template engine.
func (d *Dispatcher) ListTemplates() []template.Info {
	return d.templates.List()
}

// PreviewTemplate renders a template with sample data without sending it.
func (d *Dispatcher) PreviewTemplate(ch domain.Channel, name string, data map[string]any) (template.RenderedContent, error) {
	return d.templates.Render(ch, name, data)
}

// Channels returns all registered delivery channels.
func (d *Dispatcher) Channels() []domain.Channel {
	return d.registry.Channels()
}

func (d *Dispatcher) render(n domain.Notification) (domain.RenderedMessage, error) {
	msg := domain.RenderedMessage{
		NotificationID: n.ID,
		AppID:          n.AppID,
		Channel:        n.Channel,
		From:           n.From,
		FromName:       n.FromName,
		Recipient:      n.Recipient,
		Subject:        n.Subject,
		BodyText:       n.BodyText,
		BodyHTML:       n.BodyHTML,
		Headers:        n.Headers,
		Metadata:       n.Metadata,
	}

	if strings.TrimSpace(n.Template) != "" {
		rendered, err := d.templates.Render(n.Channel, n.Template, n.Data)
		if err != nil {
			return domain.RenderedMessage{}, err
		}
		if msg.Subject == "" {
			msg.Subject = rendered.Subject
		}
		if msg.BodyText == "" {
			msg.BodyText = rendered.BodyText
		}
		if msg.BodyHTML == "" {
			msg.BodyHTML = rendered.BodyHTML
		}
	}

	return msg, nil
}

func (d *Dispatcher) deliverWithRetry(ctx context.Context, n domain.Notification, msg domain.RenderedMessage) (domain.SendResult, error) {
	sender, err := d.registry.Get(n.Channel)
	if err != nil {
		return domain.SendResult{}, err
	}

	var lastErr error
	backoff := d.retry.InitialBackoff

	for attempt := 1; attempt <= d.retry.MaxAttempts; attempt++ {
		d.store.Save(domain.SendResult{
			NotificationID: n.ID,
			Channel:        n.Channel,
			Provider:       sender.Name(),
			Status:         domain.StatusSending,
			Attempts:       attempt,
			CreatedAt:      n.CreatedAt,
			UpdatedAt:      time.Now().UTC(),
		}, n.IdempotencyKey)

		res, err := sender.Send(ctx, msg)
		if err == nil {
			res.NotificationID = n.ID
			res.Channel = n.Channel
			res.Attempts = attempt
			res.CreatedAt = n.CreatedAt
			res.UpdatedAt = time.Now().UTC()
			res.Status = domain.StatusSent
			d.store.Save(res, n.IdempotencyKey)
			return res, nil
		}

		lastErr = err
		d.log.Warn("notification delivery attempt failed",
			"notification_id", n.ID,
			"channel", n.Channel,
			"provider", sender.Name(),
			"attempt", attempt,
			"max_attempts", d.retry.MaxAttempts,
			"retryable", domain.IsRetryable(err),
			"error", err,
		)

		if !domain.IsRetryable(err) || attempt == d.retry.MaxAttempts {
			break
		}

		select {
		case <-ctx.Done():
			lastErr = ctx.Err()
			goto failed
		case <-time.After(backoff):
		}

		backoff *= 2
		if backoff > d.retry.MaxBackoff {
			backoff = d.retry.MaxBackoff
		}
	}

failed:
	failedRes := domain.SendResult{
		NotificationID: n.ID,
		Channel:        n.Channel,
		Provider:       sender.Name(),
		Status:         domain.StatusFailed,
		Attempts:       d.retry.MaxAttempts,
		Error:          lastErr.Error(),
		CreatedAt:      n.CreatedAt,
		UpdatedAt:      time.Now().UTC(),
	}
	if !domain.IsRetryable(lastErr) {
		failedRes.Attempts = 1
	}
	d.store.Save(failedRes, n.IdempotencyKey)
	return failedRes, lastErr
}

func newNotificationID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return fmt.Sprintf("ntf_%s", hex.EncodeToString(b))
}
