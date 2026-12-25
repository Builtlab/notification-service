package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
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
// It is transport-agnostic and shared by HTTP handlers and broker consumers (Memory, Redis, RabbitMQ, Kafka).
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
	if existing, ok, err := d.store.GetByIdempotencyKey(ctx, n.IdempotencyKey); err != nil {
		d.log.Warn("idempotency lookup failed", "error", err)
	} else if ok {
		existing.IdempotentReplay = true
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
	rendered, err := d.render(ctx, n)
	if err != nil {
		return domain.SendResult{}, err
	}

	if (n.Async || (n.ScheduledAt != nil && !n.ScheduledAt.IsZero())) && d.publisher != nil {
		queued := domain.SendResult{
			NotificationID: n.ID,
			Channel:        n.Channel,
			Status:         domain.StatusQueued,
			CreatedAt:      n.CreatedAt,
			UpdatedAt:      time.Now().UTC(),
		}
		d.saveRecord(ctx, n, rendered.Subject, queued, false)

		if err := d.publisher.Publish(ctx, n); err != nil {
			queued.Status = domain.StatusFailed
			queued.Error = err.Error()
			queued.UpdatedAt = time.Now().UTC()
			d.saveRecord(ctx, n, rendered.Subject, queued, true)
			return queued, err
		}
		d.saveRecord(ctx, n, rendered.Subject, queued, true)
		return queued, nil
	}

	return d.deliverWithRetry(ctx, n, rendered)
}

// Process is the broker.Handler entrypoint used by async workers (MemoryBroker, RedisBroker, RabbitMQ, Kafka).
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

	rendered, err := d.render(ctx, n)
	if err != nil {
		now := time.Now().UTC()
		d.saveRecord(ctx, n, n.Subject, domain.SendResult{
			NotificationID: n.ID,
			Channel:        n.Channel,
			Status:         domain.StatusFailed,
			Error:          err.Error(),
			CreatedAt:      n.CreatedAt,
			UpdatedAt:      now,
		}, false)
		return err
	}

	_, err = d.deliverWithRetry(ctx, n, rendered)
	return err
}

// ProcessOnce executes a single delivery attempt for brokers that manage retries themselves (e.g. River).
func (d *Dispatcher) ProcessOnce(ctx context.Context, n domain.Notification, attempt, maxAttempts int) error {
	if err := n.Validate(); err != nil {
		return err
	}
	if n.ID == "" {
		n.ID = newNotificationID()
	}
	if n.CreatedAt.IsZero() {
		n.CreatedAt = time.Now().UTC()
	}

	rendered, err := d.render(ctx, n)
	if err != nil {
		d.saveRecord(ctx, n, n.Subject, domain.SendResult{
			NotificationID: n.ID,
			Channel:        n.Channel,
			Status:         domain.StatusFailed,
			Attempts:       attempt,
			Error:          err.Error(),
			CreatedAt:      n.CreatedAt,
			UpdatedAt:      time.Now().UTC(),
		}, false)
		return err
	}

	sender, err := d.registry.Get(n.Channel)
	if err != nil {
		return err
	}

	d.saveRecord(ctx, n, rendered.Subject, domain.SendResult{
		NotificationID: n.ID,
		Channel:        n.Channel,
		Provider:       sender.Name(),
		Status:         domain.StatusSending,
		Attempts:       attempt,
		CreatedAt:      n.CreatedAt,
		UpdatedAt:      time.Now().UTC(),
	}, false)

	start := time.Now()
	res, err := sender.Send(ctx, rendered)
	durationMs := time.Since(start).Milliseconds()

	if err == nil {
		res.NotificationID = n.ID
		res.Channel = n.Channel
		res.Attempts = attempt
		res.CreatedAt = n.CreatedAt
		res.UpdatedAt = time.Now().UTC()
		res.Status = domain.StatusSent
		d.saveRecord(ctx, n, rendered.Subject, res, false)
		d.recordAttempt(ctx, DeliveryAttempt{
			NotificationID: n.ID,
			AttemptNumber:  attempt,
			Provider:       sender.Name(),
			Status:         domain.StatusSent,
			DurationMs:     durationMs,
			CreatedAt:      time.Now().UTC(),
		})
		return nil
	}

	var statusCode int
	var de *domain.DeliveryError
	if errors.As(err, &de) {
		statusCode = de.StatusCode
	}
	retryable := domain.IsRetryable(err)

	d.recordAttempt(ctx, DeliveryAttempt{
		NotificationID: n.ID,
		AttemptNumber:  attempt,
		Provider:       sender.Name(),
		Status:         domain.StatusFailed,
		StatusCode:     statusCode,
		Retryable:      retryable,
		Error:          err.Error(),
		DurationMs:     durationMs,
		CreatedAt:      time.Now().UTC(),
	})

	finalStatus := domain.StatusFailed
	if retryable && attempt < maxAttempts {
		finalStatus = domain.StatusQueued
	}
	d.saveRecord(ctx, n, rendered.Subject, domain.SendResult{
		NotificationID: n.ID,
		Channel:        n.Channel,
		Provider:       sender.Name(),
		Status:         finalStatus,
		Attempts:       attempt,
		Error:          err.Error(),
		CreatedAt:      n.CreatedAt,
		UpdatedAt:      time.Now().UTC(),
	}, false)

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
func (d *Dispatcher) GetStatus(ctx context.Context, id string) (domain.SendResult, error) {
	res, ok, err := d.store.GetByID(ctx, id)
	if err != nil {
		return domain.SendResult{}, err
	}
	if !ok {
		return domain.SendResult{}, domain.ErrNotificationNotFound
	}
	return res, nil
}

// ListNotifications returns notification delivery history matching filter.
func (d *Dispatcher) ListNotifications(ctx context.Context, filter ListFilter) ([]NotificationSummary, error) {
	return d.store.List(ctx, filter)
}

// ListAttempts returns delivery attempts for a given notification ID.
func (d *Dispatcher) ListAttempts(ctx context.Context, notificationID string) ([]DeliveryAttempt, error) {
	return d.store.ListAttempts(ctx, notificationID)
}

// GetMetrics returns aggregated dashboard metrics for the given duration window.
func (d *Dispatcher) GetMetrics(ctx context.Context, windowName string, window time.Duration) (MetricsReport, error) {
	report, err := d.store.GetMetrics(ctx, window)
	if err != nil {
		return MetricsReport{}, err
	}
	report.Window = windowName
	return report, nil
}

// PingStore checks persistence backend health.
func (d *Dispatcher) PingStore(ctx context.Context) error {
	return d.store.Ping(ctx)
}

// ListTemplates exposes available templates from the template engine.
func (d *Dispatcher) ListTemplates(ctx context.Context, appID string, ch domain.Channel) ([]template.Info, error) {
	return d.templates.ListAll(ctx, appID, ch)
}

// UpsertTemplate creates or updates a dynamic template by (app_id, channel, name, locale).
func (d *Dispatcher) UpsertTemplate(ctx context.Context, t template.StoredTemplate) (template.StoredTemplate, error) {
	return d.templates.Upsert(ctx, t)
}

// UpdateTemplate updates a dynamic template by ID.
func (d *Dispatcher) UpdateTemplate(ctx context.Context, t template.StoredTemplate) (template.StoredTemplate, error) {
	return d.templates.UpdateByID(ctx, t)
}

// GetTemplate retrieves a dynamic template by ID.
func (d *Dispatcher) GetTemplate(ctx context.Context, id string) (template.StoredTemplate, error) {
	return d.templates.GetByID(ctx, id)
}

// DeleteTemplate removes a dynamic template by ID.
func (d *Dispatcher) DeleteTemplate(ctx context.Context, id string) error {
	return d.templates.Delete(ctx, id)
}

// PreviewTemplate renders a saved template with sample data without sending it.
func (d *Dispatcher) PreviewTemplate(ctx context.Context, appID string, ch domain.Channel, name, locale string, data map[string]any) (template.RenderedContent, error) {
	return d.templates.RenderForApp(ctx, appID, ch, name, locale, data)
}

// PreviewTemplateDraft renders inline draft template content without persisting it.
func (d *Dispatcher) PreviewTemplateDraft(subject, bodyHTML, bodyText string, data map[string]any) (template.RenderedContent, error) {
	return template.PreviewSource(subject, bodyHTML, bodyText, data)
}

// Channels returns all registered delivery channels.
func (d *Dispatcher) Channels() []domain.Channel {
	return d.registry.Channels()
}

func (d *Dispatcher) render(ctx context.Context, n domain.Notification) (domain.RenderedMessage, error) {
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
		rendered, err := d.templates.RenderForApp(ctx, n.AppID, n.Channel, n.Template, n.Locale, n.Data)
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
	attemptsRun := 0

	for attempt := 1; attempt <= d.retry.MaxAttempts; attempt++ {
		attemptsRun = attempt
		d.saveRecord(ctx, n, msg.Subject, domain.SendResult{
			NotificationID: n.ID,
			Channel:        n.Channel,
			Provider:       sender.Name(),
			Status:         domain.StatusSending,
			Attempts:       attempt,
			CreatedAt:      n.CreatedAt,
			UpdatedAt:      time.Now().UTC(),
		}, false)

		start := time.Now()
		res, err := sender.Send(ctx, msg)
		durationMs := time.Since(start).Milliseconds()

		if err == nil {
			res.NotificationID = n.ID
			res.Channel = n.Channel
			res.Attempts = attempt
			res.CreatedAt = n.CreatedAt
			res.UpdatedAt = time.Now().UTC()
			res.Status = domain.StatusSent
			d.saveRecord(ctx, n, msg.Subject, res, true)
			d.recordAttempt(ctx, DeliveryAttempt{
				NotificationID: n.ID,
				AttemptNumber:  attempt,
				Provider:       sender.Name(),
				Status:         domain.StatusSent,
				DurationMs:     durationMs,
				CreatedAt:      time.Now().UTC(),
			})
			return res, nil
		}

		lastErr = err
		var statusCode int
		var de *domain.DeliveryError
		if errors.As(err, &de) {
			statusCode = de.StatusCode
		}
		retryable := domain.IsRetryable(err)

		d.recordAttempt(ctx, DeliveryAttempt{
			NotificationID: n.ID,
			AttemptNumber:  attempt,
			Provider:       sender.Name(),
			Status:         domain.StatusFailed,
			StatusCode:     statusCode,
			Retryable:      retryable,
			Error:          err.Error(),
			DurationMs:     durationMs,
			CreatedAt:      time.Now().UTC(),
		})

		d.log.Warn("notification delivery attempt failed",
			"notification_id", n.ID,
			"channel", n.Channel,
			"provider", sender.Name(),
			"attempt", attempt,
			"max_attempts", d.retry.MaxAttempts,
			"retryable", retryable,
			"error", err,
		)

		if !retryable || attempt == d.retry.MaxAttempts {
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
		Attempts:       attemptsRun,
		Error:          lastErr.Error(),
		CreatedAt:      n.CreatedAt,
		UpdatedAt:      time.Now().UTC(),
	}
	d.saveRecord(ctx, n, msg.Subject, failedRes, true)
	return failedRes, lastErr
}

func (d *Dispatcher) saveRecord(ctx context.Context, n domain.Notification, subject string, res domain.SendResult, final bool) {
	if err := d.store.Save(ctx, NotificationRecord{
		Result:         res,
		TraceID:        n.TraceID,
		IdempotencyKey: n.IdempotencyKey,
		AppID:          n.AppID,
		From:           n.From,
		FromName:       n.FromName,
		Recipient:      n.Recipient,
		Template:       n.Template,
		Subject:        subject,
		Metadata:       n.Metadata,
		Final:          final,
	}); err != nil {
		d.log.Warn("failed to persist notification record", "notification_id", res.NotificationID, "error", err)
	}
}

func (d *Dispatcher) recordAttempt(ctx context.Context, a DeliveryAttempt) {
	if err := d.store.RecordAttempt(ctx, a); err != nil {
		d.log.Warn("failed to record delivery attempt", "notification_id", a.NotificationID, "attempt", a.AttemptNumber, "error", err)
	}
}

func newNotificationID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return fmt.Sprintf("ntf_%s", hex.EncodeToString(b))
}
