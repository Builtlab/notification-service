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

	// Skip intermediate "sending" DB write for bulk/promotion campaigns to cut Postgres IOPS by ~33%.
	if !isBulkNotification(n) {
		d.saveRecord(ctx, n, rendered.Subject, domain.SendResult{
			NotificationID: n.ID,
			Channel:        n.Channel,
			Provider:       sender.Name(),
			Status:         domain.StatusSending,
			Attempts:       attempt,
			CreatedAt:      n.CreatedAt,
			UpdatedAt:      time.Now().UTC(),
		}, false)
	}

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
		attemptProvider := res.Provider
		if attemptProvider == "" {
			attemptProvider = sender.Name()
		}
		d.recordAttempt(ctx, DeliveryAttempt{
			NotificationID: n.ID,
			AttemptNumber:  attempt,
			Provider:       attemptProvider,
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
	if _, rateLimited := domain.RateLimitRetryAfter(err); rateLimited {
		finalStatus = domain.StatusQueued
	} else if retryable && attempt < maxAttempts {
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

// SendBatch dispatches multiple notifications and collects individual results.
// When all items are synchronous notifications for a single channel whose provider implements
// channel.BatchSender (e.g. Resend /emails/batch or Mailjet v3.1), it uses the provider's
// native batch HTTP API for dramatically higher throughput.
func (d *Dispatcher) SendBatch(ctx context.Context, items []domain.Notification) []BatchItemResult {
	results := make([]BatchItemResult, len(items))
	if len(items) == 0 {
		return results
	}

	if d.tryNativeProviderBatch(ctx, items, results) {
		return results
	}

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

func (d *Dispatcher) tryNativeProviderBatch(ctx context.Context, items []domain.Notification, out []BatchItemResult) bool {
	if len(items) < 2 {
		return false
	}
	ch := items[0].Channel
	for _, it := range items {
		if it.Async || (it.ScheduledAt != nil && !it.ScheduledAt.IsZero()) || it.Channel != ch || it.IdempotencyKey != "" {
			return false
		}
	}
	sender, err := d.registry.Get(ch)
	if err != nil {
		return false
	}
	bs, ok := sender.(channel.BatchSender)
	if !ok || bs.MaxBatchSize() <= 1 {
		return false
	}

	type prepared struct {
		idx      int
		notif    domain.Notification
		rendered domain.RenderedMessage
	}
	valid := make([]prepared, 0, len(items))
	for i := range items {
		n := items[i]
		if err := n.Validate(); err != nil {
			out[i] = BatchItemResult{Index: i, Error: err.Error()}
			continue
		}
		if n.ID == "" {
			n.ID = newNotificationID()
		}
		if n.CreatedAt.IsZero() {
			n.CreatedAt = time.Now().UTC()
		}
		rendered, err := d.render(ctx, n)
		if err != nil {
			out[i] = BatchItemResult{Index: i, Error: err.Error()}
			continue
		}
		valid = append(valid, prepared{idx: i, notif: n, rendered: rendered})
	}
	if len(valid) == 0 {
		return true
	}

	msgs := make([]domain.RenderedMessage, len(valid))
	for i, p := range valid {
		msgs[i] = p.rendered
	}

	start := time.Now()
	batchRes, batchErrs := bs.SendBatch(ctx, msgs)
	durationMs := time.Since(start).Milliseconds()

	for i, p := range valid {
		if batchErrs[i] != nil {
			failedRes := domain.SendResult{
				NotificationID: p.notif.ID,
				Channel:        p.notif.Channel,
				Provider:       sender.Name(),
				Status:         domain.StatusFailed,
				Attempts:       1,
				Error:          batchErrs[i].Error(),
				CreatedAt:      p.notif.CreatedAt,
				UpdatedAt:      time.Now().UTC(),
			}
			d.saveRecord(ctx, p.notif, p.rendered.Subject, failedRes, false)
			d.recordAttempt(ctx, DeliveryAttempt{
				NotificationID: p.notif.ID,
				AttemptNumber:  1,
				Provider:       sender.Name(),
				Status:         domain.StatusFailed,
				Retryable:      domain.IsRetryable(batchErrs[i]),
				Error:          batchErrs[i].Error(),
				DurationMs:     durationMs,
				CreatedAt:      time.Now().UTC(),
			})
			r := failedRes
			out[p.idx] = BatchItemResult{Index: p.idx, Result: &r, Error: batchErrs[i].Error()}
			continue
		}

		res := batchRes[i]
		res.NotificationID = p.notif.ID
		res.Channel = p.notif.Channel
		res.Attempts = 1
		res.CreatedAt = p.notif.CreatedAt
		res.UpdatedAt = time.Now().UTC()
		res.Status = domain.StatusSent
		if res.Provider == "" {
			res.Provider = sender.Name()
		}
		d.saveRecord(ctx, p.notif, p.rendered.Subject, res, false)
		d.recordAttempt(ctx, DeliveryAttempt{
			NotificationID: p.notif.ID,
			AttemptNumber:  1,
			Provider:       res.Provider,
			Status:         domain.StatusSent,
			DurationMs:     durationMs,
			CreatedAt:      time.Now().UTC(),
		})
		r := res
		out[p.idx] = BatchItemResult{Index: p.idx, Result: &r}
	}
	return true
}

func isBulkNotification(n domain.Notification) bool {
	if n.Metadata != nil && strings.EqualFold(strings.TrimSpace(n.Metadata["priority"]), "bulk") {
		return true
	}
	t := strings.ToLower(strings.TrimSpace(n.Template))
	return strings.Contains(t, "promotion") || strings.Contains(t, "campaign") || strings.Contains(t, "newsletter")
}

// WebhookDeliveryEvent represents an asynchronous provider delivery status callback
// (e.g. Resend email.delivered / email.bounced / email.failed).
type WebhookDeliveryEvent struct {
	Provider          string
	ProviderMessageID string
	EventType         string
	Reason            string
	OccurredAt        time.Time
}

// WebhookProcessResult summarizes the effect of a provider delivery webhook.
type WebhookProcessResult struct {
	NotificationID    string        `json:"notification_id,omitempty"`
	AppID             string        `json:"app_id,omitempty"`
	Template          string        `json:"template,omitempty"`
	Action            string        `json:"action"` // updated | fallback_enqueued | fallback_sent | ignored
	Status            domain.Status `json:"status,omitempty"`
	DeliveryEvent     string        `json:"delivery_event,omitempty"`
	FallbackTriggered bool          `json:"fallback_triggered,omitempty"`
}

// HandleProviderWebhook reconciles async provider delivery callbacks with stored notifications.
// For transactional emails (non-bulk/non-promotion) that fail asynchronously at the provider
// (e.g. Resend email.failed), it automatically re-dispatches once through the fallback chain
// with the failed provider excluded.
func (d *Dispatcher) HandleProviderWebhook(ctx context.Context, ev WebhookDeliveryEvent) (WebhookProcessResult, error) {
	msgID := strings.TrimSpace(ev.ProviderMessageID)
	eventType := strings.ToLower(strings.TrimSpace(ev.EventType))
	if msgID == "" || eventType == "" {
		return WebhookProcessResult{Action: "ignored"}, nil
	}

	n, existing, ok, err := d.store.GetByProviderMessageID(ctx, ev.Provider, msgID)
	if err != nil {
		return WebhookProcessResult{}, err
	}
	if !ok {
		return WebhookProcessResult{Action: "ignored", DeliveryEvent: eventType}, nil
	}

	// Ignore stale webhook events from an earlier provider attempt after fallback already replaced it.
	if existing.ProviderMessageID != "" && existing.ProviderMessageID != msgID {
		return WebhookProcessResult{
			NotificationID: existing.NotificationID,
			AppID:          n.AppID,
			Template:       n.Template,
			Action:         "ignored",
			Status:         existing.Status,
			DeliveryEvent:  eventType,
		}, nil
	}

	occurred := ev.OccurredAt
	if occurred.IsZero() {
		occurred = time.Now().UTC()
	}

	switch eventType {
	case "email.delivered":
		if err := d.store.ApplyDeliveryEvent(ctx, existing.NotificationID, domain.StatusDelivered, eventType, "", &occurred); err != nil {
			return WebhookProcessResult{}, err
		}
		return WebhookProcessResult{
			NotificationID: existing.NotificationID,
			AppID:          n.AppID,
			Template:       n.Template,
			Action:         "updated",
			Status:         domain.StatusDelivered,
			DeliveryEvent:  eventType,
		}, nil

	case "email.bounced":
		reason := strings.TrimSpace(ev.Reason)
		if reason == "" {
			reason = "provider reported email bounced"
		}
		if err := d.store.ApplyDeliveryEvent(ctx, existing.NotificationID, domain.StatusBounced, eventType, reason, nil); err != nil {
			return WebhookProcessResult{}, err
		}
		d.recordAttempt(ctx, DeliveryAttempt{
			NotificationID: existing.NotificationID,
			AttemptNumber:  existing.Attempts,
			Provider:       ev.Provider,
			Status:         domain.StatusBounced,
			Error:          reason,
			CreatedAt:      occurred,
		})
		return WebhookProcessResult{
			NotificationID: existing.NotificationID,
			AppID:          n.AppID,
			Template:       n.Template,
			Action:         "updated",
			Status:         domain.StatusBounced,
			DeliveryEvent:  eventType,
		}, nil

	case "email.failed":
		reason := strings.TrimSpace(ev.Reason)
		if reason == "" {
			reason = fmt.Sprintf("provider %s async delivery failed (%s)", ev.Provider, eventType)
		}
		d.recordAttempt(ctx, DeliveryAttempt{
			NotificationID: existing.NotificationID,
			AttemptNumber:  existing.Attempts,
			Provider:       ev.Provider,
			Status:         domain.StatusFailed,
			Error:          reason,
			CreatedAt:      occurred,
		})

		alreadyFallbacked := n.Metadata != nil && n.Metadata["webhook_fallback_done"] == "true"
		if !isBulkNotification(n) && !alreadyFallbacked && existing.Attempts < maxManualRetries {
			fallbackNotif := n
			fallbackNotif.ID = existing.NotificationID
			fallbackNotif.ScheduledAt = nil
			if fallbackNotif.CreatedAt.IsZero() {
				fallbackNotif.CreatedAt = existing.CreatedAt
			}
			metaCopy := make(map[string]string, len(n.Metadata)+2)
			for k, v := range n.Metadata {
				metaCopy[k] = v
			}
			metaCopy["webhook_fallback_done"] = "true"
			if prev := strings.TrimSpace(metaCopy["exclude_providers"]); prev != "" {
				metaCopy["exclude_providers"] = prev + "," + ev.Provider
			} else {
				metaCopy["exclude_providers"] = ev.Provider
			}
			fallbackNotif.Metadata = metaCopy

			rendered, renderErr := d.render(ctx, fallbackNotif)
			if renderErr == nil {
				if d.publisher != nil {
					fallbackNotif.Async = true
					queued := domain.SendResult{
						NotificationID: existing.NotificationID,
						Channel:        fallbackNotif.Channel,
						Provider:       existing.Provider,
						Status:         domain.StatusQueued,
						Attempts:       existing.Attempts + 1,
						Error:          "",
						CreatedAt:      existing.CreatedAt,
						UpdatedAt:      time.Now().UTC(),
					}
					if pubErr := d.publisher.Publish(ctx, fallbackNotif); pubErr == nil {
						d.saveRecord(ctx, fallbackNotif, rendered.Subject, queued, false)
						d.log.Warn("provider async email.failed triggered automatic fallback re-enqueue",
							"notification_id", existing.NotificationID,
							"failed_provider", ev.Provider,
							"template", fallbackNotif.Template,
							"reason", reason,
						)
						return WebhookProcessResult{
							NotificationID:    existing.NotificationID,
							AppID:             n.AppID,
							Template:          n.Template,
							Action:            "fallback_enqueued",
							Status:            domain.StatusQueued,
							DeliveryEvent:     eventType,
							FallbackTriggered: true,
						}, nil
					}
				} else {
					res, sendErr := d.deliverWithRetry(ctx, fallbackNotif, rendered)
					if sendErr == nil {
						return WebhookProcessResult{
							NotificationID:    existing.NotificationID,
							AppID:             n.AppID,
							Template:          n.Template,
							Action:            "fallback_sent",
							Status:            res.Status,
							DeliveryEvent:     eventType,
							FallbackTriggered: true,
						}, nil
					}
				}
			}
		}

		if err := d.store.ApplyDeliveryEvent(ctx, existing.NotificationID, domain.StatusFailed, eventType, reason, nil); err != nil {
			return WebhookProcessResult{}, err
		}
		return WebhookProcessResult{
			NotificationID: existing.NotificationID,
			AppID:          n.AppID,
			Template:       n.Template,
			Action:         "updated",
			Status:         domain.StatusFailed,
			DeliveryEvent:  eventType,
		}, nil

	case "email.complained", "email.delivery_delayed", "email.sent":
		// Record provider telemetry event without regressing terminal statuses.
		if existing.Status == domain.StatusDelivered || existing.Status == domain.StatusBounced || existing.Status == domain.StatusFailed {
			return WebhookProcessResult{
				NotificationID: existing.NotificationID,
				AppID:          n.AppID,
				Template:       n.Template,
				Action:         "ignored",
				Status:         existing.Status,
				DeliveryEvent:  eventType,
			}, nil
		}
		if err := d.store.ApplyDeliveryEvent(ctx, existing.NotificationID, "", eventType, "", nil); err != nil {
			return WebhookProcessResult{}, err
		}
		return WebhookProcessResult{
			NotificationID: existing.NotificationID,
			AppID:          n.AppID,
			Template:       n.Template,
			Action:         "updated",
			Status:         existing.Status,
			DeliveryEvent:  eventType,
		}, nil

	default:
		return WebhookProcessResult{
			NotificationID: existing.NotificationID,
			AppID:          n.AppID,
			Template:       n.Template,
			Action:         "ignored",
			Status:         existing.Status,
			DeliveryEvent:  eventType,
		}, nil
	}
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

const maxManualRetries = 5

// Retry re-enqueues a failed notification for delivery using its persisted payload.
func (d *Dispatcher) Retry(ctx context.Context, id string) (domain.SendResult, error) {
	n, existing, ok, err := d.store.GetPayload(ctx, id)
	if err != nil {
		return domain.SendResult{}, err
	}
	if !ok {
		return domain.SendResult{}, domain.ErrNotificationNotFound
	}
	if existing.Status != domain.StatusFailed {
		return existing, fmt.Errorf("%w: notification %s has status %q (only failed notifications can be retried)", domain.ErrRetryNotAllowed, id, existing.Status)
	}
	if existing.Attempts >= maxManualRetries {
		return existing, fmt.Errorf("%w: notification %s reached maximum manual retry limit (%d)", domain.ErrRetryNotAllowed, id, maxManualRetries)
	}

	n.ID = id
	n.ScheduledAt = nil
	if n.CreatedAt.IsZero() {
		n.CreatedAt = existing.CreatedAt
	}

	rendered, err := d.render(ctx, n)
	if err != nil {
		return existing, err
	}

	nextAttempt := existing.Attempts + 1
	if d.publisher != nil {
		n.Async = true
		queued := domain.SendResult{
			NotificationID: id,
			Channel:        n.Channel,
			Provider:       existing.Provider,
			Status:         domain.StatusQueued,
			Attempts:       nextAttempt,
			Error:          "",
			CreatedAt:      existing.CreatedAt,
			UpdatedAt:      time.Now().UTC(),
		}
		if err := d.publisher.Publish(ctx, n); err != nil {
			queued.Status = domain.StatusFailed
			queued.Error = err.Error()
			queued.UpdatedAt = time.Now().UTC()
			d.saveRecord(ctx, n, rendered.Subject, queued, false)
			return queued, err
		}
		d.saveRecord(ctx, n, rendered.Subject, queued, false)
		return queued, nil
	}

	return d.deliverWithRetry(ctx, n, rendered)
}

// RetryFailed re-enqueues multiple failed notifications by explicit IDs or by trace_id/app_id filter.
func (d *Dispatcher) RetryFailed(ctx context.Context, ids []string, traceID, appID string, limit int) ([]BatchItemResult, error) {
	targetIDs := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		targetIDs = append(targetIDs, id)
	}

	if len(targetIDs) == 0 {
		if limit <= 0 || limit > 100 {
			limit = 100
		}
		items, err := d.store.List(ctx, ListFilter{
			TraceID: strings.TrimSpace(traceID),
			AppID:   strings.TrimSpace(appID),
			Status:  domain.StatusFailed,
			Limit:   limit,
		})
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			targetIDs = append(targetIDs, item.NotificationID)
		}
	}

	results := make([]BatchItemResult, len(targetIDs))
	for i, id := range targetIDs {
		res, err := d.Retry(ctx, id)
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
	return results, nil
}

// ListNotifications returns notification delivery history matching filter.
func (d *Dispatcher) ListNotifications(ctx context.Context, filter ListFilter) ([]NotificationSummary, error) {
	return d.store.List(ctx, filter)
}

// ListBatches returns aggregated per-trace_id batch summaries.
func (d *Dispatcher) ListBatches(ctx context.Context, filter BatchFilter) ([]BatchSummary, error) {
	return d.store.ListBatches(ctx, filter)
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
			attemptProvider := res.Provider
			if attemptProvider == "" {
				attemptProvider = sender.Name()
			}
			d.recordAttempt(ctx, DeliveryAttempt{
				NotificationID: n.ID,
				AttemptNumber:  attempt,
				Provider:       attemptProvider,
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
	payloadCopy := n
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
		Payload:        &payloadCopy,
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
