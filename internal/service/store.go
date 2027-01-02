package service

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// NotificationRecord holds the full persisted state of a notification.
type NotificationRecord struct {
	Result         domain.SendResult
	TraceID        string
	IdempotencyKey string
	AppID          string
	From           string
	FromName       string
	Recipient      domain.Recipient
	Template       string
	Subject        string
	Metadata       map[string]string
	Payload        *domain.Notification
	// Final indicates a terminal HTTP request outcome (queued/sent/failed) that should
	// be committed atomically with an audit_logs entry when running in an HTTP request context.
	Final bool
}

// DeliveryAttempt records an individual provider send attempt for audit and debugging.
type DeliveryAttempt struct {
	NotificationID string        `json:"notification_id"`
	AttemptNumber  int           `json:"attempt_number"`
	Provider       string        `json:"provider"`
	Status         domain.Status `json:"status"`
	StatusCode     int           `json:"status_code"`
	Retryable      bool          `json:"retryable"`
	Error          string        `json:"error,omitempty"`
	DurationMs     int64         `json:"duration_ms"`
	CreatedAt      time.Time     `json:"created_at"`
}

// MetricsSummary holds top-level dashboard KPIs for a time window.
type MetricsSummary struct {
	Total          int64   `json:"total"`
	Sent           int64   `json:"sent"`
	Failed         int64   `json:"failed"`
	Queued         int64   `json:"queued"`
	Sending        int64   `json:"sending"`
	SuccessRate    float64 `json:"success_rate"`
	AvgLatencyMs   float64 `json:"avg_latency_ms"`
	ActiveAPIKeys  int64   `json:"active_api_keys"`
	TotalTemplates int64   `json:"total_templates"`
}

type ChannelMetric struct {
	Channel domain.Channel `json:"channel"`
	Total   int64          `json:"total"`
	Sent    int64          `json:"sent"`
	Failed  int64          `json:"failed"`
}

type AppMetric struct {
	AppID  string `json:"app_id"`
	Total  int64  `json:"total"`
	Sent   int64  `json:"sent"`
	Failed int64  `json:"failed"`
}

type TimeBucketMetric struct {
	Bucket time.Time `json:"bucket"`
	Total  int64     `json:"total"`
	Sent   int64     `json:"sent"`
	Failed int64     `json:"failed"`
}

type ProviderDailyMetric struct {
	Day      string `json:"day"` // YYYY-MM-DD (UTC)
	Provider string `json:"provider"`
	Total    int64  `json:"total"`
	Sent     int64  `json:"sent"`
	Failed   int64  `json:"failed"`
}

type QueueMetrics struct {
	Available int64 `json:"available"`
	Scheduled int64 `json:"scheduled"`
	Running   int64 `json:"running"`
	Retryable int64 `json:"retryable"`
	Completed int64 `json:"completed"`
	Discarded int64 `json:"discarded"`
	Cancelled int64 `json:"cancelled"`
}

// MetricsReport is returned by GET /api/v1/admin/metrics.
type MetricsReport struct {
	Window          string                `json:"window"`
	GeneratedAt     time.Time             `json:"generated_at"`
	Summary         MetricsSummary        `json:"summary"`
	ByChannel       []ChannelMetric       `json:"by_channel"`
	ByApp           []AppMetric           `json:"by_app"`
	ByProviderDaily []ProviderDailyMetric `json:"by_provider_daily"`
	Timeseries      []TimeBucketMetric    `json:"timeseries"`
	Queue           QueueMetrics          `json:"queue"`
}

// ListFilter filters notification history queries.
type ListFilter struct {
	TraceID  string
	AppID    string
	Channel  domain.Channel
	Status   domain.Status
	Provider string
	Limit    int
	Offset   int
}

// NotificationSummary is returned by notification history listing endpoints.
type NotificationSummary struct {
	NotificationID    string         `json:"notification_id"`
	TraceID           string         `json:"trace_id,omitempty"`
	AppID             string         `json:"app_id,omitempty"`
	Channel           domain.Channel `json:"channel"`
	RecipientEmail    string         `json:"recipient_email,omitempty"`
	RecipientPhone    string         `json:"recipient_phone,omitempty"`
	Template          string         `json:"template,omitempty"`
	Subject           string         `json:"subject,omitempty"`
	Status            domain.Status  `json:"status"`
	DeliveryEvent     string         `json:"delivery_event,omitempty"`
	DeliveredAt       *time.Time     `json:"delivered_at,omitempty"`
	Provider          string         `json:"provider,omitempty"`
	ProviderMessageID string         `json:"provider_message_id,omitempty"`
	Attempts          int            `json:"attempts"`
	Error             string         `json:"error,omitempty"`
	CreatedAt         time.Time      `json:"created_at"`
	UpdatedAt         time.Time      `json:"updated_at"`
}

// BatchFilter filters batch/campaign summary queries.
type BatchFilter struct {
	AppID    string
	Template string
	Limit    int
	Offset   int
}

// BatchSummary aggregates delivery counts for all notifications sharing a trace_id.
type BatchSummary struct {
	TraceID   string         `json:"trace_id"`
	AppID     string         `json:"app_id,omitempty"`
	Template  string         `json:"template,omitempty"`
	Subject   string         `json:"subject,omitempty"`
	Channel   domain.Channel `json:"channel"`
	Total     int64          `json:"total"`
	Sent      int64          `json:"sent"`
	Failed    int64          `json:"failed"`
	Queued    int64          `json:"queued"`
	Sending   int64          `json:"sending"`
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
}

// Store persists notification records, delivery attempts, and idempotency keys.
// Implementations: PostgresStore (production) and MemoryStore (dev/tests).
type Store interface {
	Save(ctx context.Context, rec NotificationRecord) error
	RecordAttempt(ctx context.Context, attempt DeliveryAttempt) error
	ListAttempts(ctx context.Context, notificationID string) ([]DeliveryAttempt, error)
	GetByID(ctx context.Context, id string) (domain.SendResult, bool, error)
	GetPayload(ctx context.Context, id string) (domain.Notification, domain.SendResult, bool, error)
	GetByProviderMessageID(ctx context.Context, provider, messageID string) (domain.Notification, domain.SendResult, bool, error)
	ApplyDeliveryEvent(ctx context.Context, notificationID string, status domain.Status, deliveryEvent, errMsg string, deliveredAt *time.Time) error
	GetByIdempotencyKey(ctx context.Context, key string) (domain.SendResult, bool, error)
	List(ctx context.Context, filter ListFilter) ([]NotificationSummary, error)
	ListBatches(ctx context.Context, filter BatchFilter) ([]BatchSummary, error)
	GetMetrics(ctx context.Context, window time.Duration) (MetricsReport, error)
	Ping(ctx context.Context) error
}

type storeEntry struct {
	record    NotificationRecord
	expiresAt time.Time
}

// MemoryStore is a concurrency-safe in-memory store with TTL expiration.
type MemoryStore struct {
	mu       sync.RWMutex
	ttl      time.Duration
	byID     map[string]storeEntry
	byIdemp  map[string]string // idempotencyKey -> notificationID
	attempts map[string][]DeliveryAttempt
}

func NewMemoryStore(ttl time.Duration) *MemoryStore {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return &MemoryStore{
		ttl:      ttl,
		byID:     make(map[string]storeEntry),
		byIdemp:  make(map[string]string),
		attempts: make(map[string][]DeliveryAttempt),
	}
}

func (s *MemoryStore) Save(_ context.Context, rec NotificationRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	s.byID[rec.Result.NotificationID] = storeEntry{
		record:    rec,
		expiresAt: now.Add(s.ttl),
	}
	if rec.IdempotencyKey != "" {
		s.byIdemp[rec.IdempotencyKey] = rec.Result.NotificationID
	}
	return nil
}

func (s *MemoryStore) RecordAttempt(_ context.Context, a DeliveryAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts[a.NotificationID] = append(s.attempts[a.NotificationID], a)
	return nil
}

func (s *MemoryStore) ListAttempts(_ context.Context, notificationID string) ([]DeliveryAttempt, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := s.attempts[notificationID]
	out := make([]DeliveryAttempt, len(list))
	copy(out, list)
	return out, nil
}

func (s *MemoryStore) GetMetrics(_ context.Context, window time.Duration) (MetricsReport, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().UTC()
	cutoff := now.Add(-window)
	report := MetricsReport{
		GeneratedAt:     now,
		ByChannel:       []ChannelMetric{},
		ByApp:           []AppMetric{},
		ByProviderDaily: []ProviderDailyMetric{},
		Timeseries:      []TimeBucketMetric{},
	}

	chMap := map[domain.Channel]*ChannelMetric{}
	appMap := map[string]*AppMetric{}
	pdMap := map[string]*ProviderDailyMetric{}
	var latencySum int64
	var latencyCount int64

	for _, entry := range s.byID {
		if now.After(entry.expiresAt) || entry.record.Result.CreatedAt.Before(cutoff) {
			continue
		}
		res := entry.record.Result
		report.Summary.Total++
		switch res.Status {
		case domain.StatusSent, domain.StatusDelivered:
			report.Summary.Sent++
		case domain.StatusFailed, domain.StatusBounced:
			report.Summary.Failed++
		case domain.StatusQueued:
			report.Summary.Queued++
		case domain.StatusSending:
			report.Summary.Sending++
		}

		cm, ok := chMap[res.Channel]
		if !ok {
			cm = &ChannelMetric{Channel: res.Channel}
			chMap[res.Channel] = cm
		}
		cm.Total++
		if res.Status == domain.StatusSent || res.Status == domain.StatusDelivered {
			cm.Sent++
		} else if res.Status == domain.StatusFailed || res.Status == domain.StatusBounced {
			cm.Failed++
		}

		appID := entry.record.AppID
		if appID == "" {
			appID = "unknown"
		}
		am, ok := appMap[appID]
		if !ok {
			am = &AppMetric{AppID: appID}
			appMap[appID] = am
		}
		am.Total++
		if res.Status == domain.StatusSent || res.Status == domain.StatusDelivered {
			am.Sent++
		} else if res.Status == domain.StatusFailed || res.Status == domain.StatusBounced {
			am.Failed++
		}

		for _, a := range s.attempts[res.NotificationID] {
			latencySum += a.DurationMs
			latencyCount++
			day := a.CreatedAt.UTC().Format("2006-01-02")
			prov := a.Provider
			if prov == "" {
				prov = "unknown"
			}
			key := day + "|" + prov
			pm, ok := pdMap[key]
			if !ok {
				pm = &ProviderDailyMetric{Day: day, Provider: prov}
				pdMap[key] = pm
			}
			pm.Total++
			if a.Status == domain.StatusSent {
				pm.Sent++
			} else if a.Status == domain.StatusFailed {
				pm.Failed++
			}
		}
	}

	if done := report.Summary.Sent + report.Summary.Failed; done > 0 {
		report.Summary.SuccessRate = float64(report.Summary.Sent) * 100 / float64(done)
	}
	if latencyCount > 0 {
		report.Summary.AvgLatencyMs = float64(latencySum) / float64(latencyCount)
	}
	for _, cm := range chMap {
		report.ByChannel = append(report.ByChannel, *cm)
	}
	for _, am := range appMap {
		report.ByApp = append(report.ByApp, *am)
	}
	for _, pm := range pdMap {
		report.ByProviderDaily = append(report.ByProviderDaily, *pm)
	}
	sort.Slice(report.ByProviderDaily, func(i, j int) bool {
		if report.ByProviderDaily[i].Day != report.ByProviderDaily[j].Day {
			return report.ByProviderDaily[i].Day > report.ByProviderDaily[j].Day
		}
		return report.ByProviderDaily[i].Sent > report.ByProviderDaily[j].Sent
	})
	return report, nil
}

func (s *MemoryStore) GetByID(_ context.Context, id string) (domain.SendResult, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.byID[id]
	if !ok || time.Now().UTC().After(entry.expiresAt) {
		return domain.SendResult{}, false, nil
	}
	return entry.record.Result, true, nil
}

func (s *MemoryStore) GetByIdempotencyKey(_ context.Context, key string) (domain.SendResult, bool, error) {
	if key == "" {
		return domain.SendResult{}, false, nil
	}
	s.mu.RLock()
	id, ok := s.byIdemp[key]
	if !ok {
		s.mu.RUnlock()
		return domain.SendResult{}, false, nil
	}
	entry, ok := s.byID[id]
	s.mu.RUnlock()
	if !ok || time.Now().UTC().After(entry.expiresAt) {
		return domain.SendResult{}, false, nil
	}
	return entry.record.Result, true, nil
}

func (s *MemoryStore) GetPayload(_ context.Context, id string) (domain.Notification, domain.SendResult, bool, error) {
	s.mu.RLock()
	entry, ok := s.byID[id]
	s.mu.RUnlock()
	if !ok || time.Now().UTC().After(entry.expiresAt) {
		return domain.Notification{}, domain.SendResult{}, false, nil
	}
	if entry.record.Payload != nil {
		return *entry.record.Payload, entry.record.Result, true, nil
	}
	return domain.Notification{
		ID:        entry.record.Result.NotificationID,
		TraceID:   entry.record.TraceID,
		AppID:     entry.record.AppID,
		Channel:   entry.record.Result.Channel,
		From:      entry.record.From,
		FromName:  entry.record.FromName,
		Recipient: entry.record.Recipient,
		Template:  entry.record.Template,
		Subject:   entry.record.Subject,
		Metadata:  entry.record.Metadata,
		CreatedAt: entry.record.Result.CreatedAt,
	}, entry.record.Result, true, nil
}

func (s *MemoryStore) GetByProviderMessageID(_ context.Context, provider, messageID string) (domain.Notification, domain.SendResult, bool, error) {
	if messageID == "" {
		return domain.Notification{}, domain.SendResult{}, false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().UTC()
	var (
		matched storeEntry
		found   bool
	)
	for _, entry := range s.byID {
		if now.After(entry.expiresAt) {
			continue
		}
		if entry.record.Result.ProviderMessageID != messageID {
			continue
		}
		if provider != "" && entry.record.Result.Provider != provider {
			continue
		}
		if !found || entry.record.Result.UpdatedAt.After(matched.record.Result.UpdatedAt) {
			matched = entry
			found = true
		}
	}
	if !found {
		return domain.Notification{}, domain.SendResult{}, false, nil
	}
	if matched.record.Payload != nil {
		return *matched.record.Payload, matched.record.Result, true, nil
	}
	return domain.Notification{
		ID:        matched.record.Result.NotificationID,
		TraceID:   matched.record.TraceID,
		AppID:     matched.record.AppID,
		Channel:   matched.record.Result.Channel,
		From:      matched.record.From,
		FromName:  matched.record.FromName,
		Recipient: matched.record.Recipient,
		Template:  matched.record.Template,
		Subject:   matched.record.Subject,
		Metadata:  matched.record.Metadata,
		CreatedAt: matched.record.Result.CreatedAt,
	}, matched.record.Result, true, nil
}

func (s *MemoryStore) ApplyDeliveryEvent(_ context.Context, notificationID string, status domain.Status, deliveryEvent, errMsg string, deliveredAt *time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.byID[notificationID]
	if !ok {
		return nil
	}
	if status != "" {
		entry.record.Result.Status = status
	}
	if deliveryEvent != "" {
		entry.record.Result.DeliveryEvent = deliveryEvent
	}
	if errMsg != "" || status == domain.StatusDelivered || status == domain.StatusSent {
		entry.record.Result.Error = errMsg
	}
	if deliveredAt != nil {
		t := deliveredAt.UTC()
		entry.record.Result.DeliveredAt = &t
	}
	entry.record.Result.UpdatedAt = time.Now().UTC()
	s.byID[notificationID] = entry
	return nil
}

func (s *MemoryStore) List(_ context.Context, filter ListFilter) ([]NotificationSummary, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().UTC()
	all := make([]NotificationSummary, 0, len(s.byID))
	for _, entry := range s.byID {
		if now.After(entry.expiresAt) {
			continue
		}
		rec := entry.record
		if filter.TraceID != "" && rec.TraceID != filter.TraceID {
			continue
		}
		if filter.AppID != "" && rec.AppID != filter.AppID {
			continue
		}
		if filter.Channel != "" && rec.Result.Channel != filter.Channel {
			continue
		}
		if filter.Status != "" && rec.Result.Status != filter.Status {
			continue
		}
		if filter.Provider != "" && rec.Result.Provider != filter.Provider {
			continue
		}
		all = append(all, NotificationSummary{
			NotificationID:    rec.Result.NotificationID,
			TraceID:           rec.TraceID,
			AppID:             rec.AppID,
			Channel:           rec.Result.Channel,
			RecipientEmail:    rec.Recipient.Email,
			RecipientPhone:    rec.Recipient.Phone,
			Template:          rec.Template,
			Subject:           rec.Subject,
			Status:            rec.Result.Status,
			DeliveryEvent:     rec.Result.DeliveryEvent,
			DeliveredAt:       rec.Result.DeliveredAt,
			Provider:          rec.Result.Provider,
			ProviderMessageID: rec.Result.ProviderMessageID,
			Attempts:          rec.Result.Attempts,
			Error:             rec.Result.Error,
			CreatedAt:         rec.Result.CreatedAt,
			UpdatedAt:         rec.Result.UpdatedAt,
		})
	}

	sort.Slice(all, func(i, j int) bool {
		return all[i].CreatedAt.After(all[j].CreatedAt)
	})

	if filter.Offset >= len(all) {
		return []NotificationSummary{}, nil
	}
	all = all[filter.Offset:]
	limit := filter.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

func (s *MemoryStore) ListBatches(_ context.Context, filter BatchFilter) ([]BatchSummary, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().UTC()
	byTrace := make(map[string]*BatchSummary)
	for _, entry := range s.byID {
		if now.After(entry.expiresAt) {
			continue
		}
		rec := entry.record
		if rec.TraceID == "" {
			continue
		}
		if filter.AppID != "" && rec.AppID != filter.AppID {
			continue
		}
		if filter.Template != "" && rec.Template != filter.Template {
			continue
		}
		b, ok := byTrace[rec.TraceID]
		if !ok {
			b = &BatchSummary{
				TraceID:   rec.TraceID,
				AppID:     rec.AppID,
				Template:  rec.Template,
				Subject:   rec.Subject,
				Channel:   rec.Result.Channel,
				CreatedAt: rec.Result.CreatedAt,
				UpdatedAt: rec.Result.UpdatedAt,
			}
			byTrace[rec.TraceID] = b
		}
		b.Total++
		switch rec.Result.Status {
		case domain.StatusSent, domain.StatusDelivered:
			b.Sent++
		case domain.StatusFailed, domain.StatusBounced:
			b.Failed++
		case domain.StatusQueued:
			b.Queued++
		case domain.StatusSending:
			b.Sending++
		}
		if rec.Result.CreatedAt.Before(b.CreatedAt) {
			b.CreatedAt = rec.Result.CreatedAt
		}
		if rec.Result.UpdatedAt.After(b.UpdatedAt) {
			b.UpdatedAt = rec.Result.UpdatedAt
		}
	}

	out := make([]BatchSummary, 0, len(byTrace))
	for _, b := range byTrace {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	if filter.Offset >= len(out) {
		return []BatchSummary{}, nil
	}
	out = out[filter.Offset:]
	limit := filter.Limit
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemoryStore) Ping(_ context.Context) error {
	return nil
}
