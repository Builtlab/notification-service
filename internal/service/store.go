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
	// Final indicates a terminal HTTP request outcome (queued/sent/failed) that should
	// be committed atomically with an audit_logs entry when running in an HTTP request context.
	Final bool
}

// DeliveryAttempt records an individual provider send attempt for audit and debugging.
type DeliveryAttempt struct {
	NotificationID string
	AttemptNumber  int
	Provider       string
	Status         domain.Status
	StatusCode     int
	Retryable      bool
	Error          string
	DurationMs     int64
	CreatedAt      time.Time
}

// ListFilter filters notification history queries.
type ListFilter struct {
	TraceID string
	AppID   string
	Channel domain.Channel
	Status  domain.Status
	Limit   int
	Offset  int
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
	Provider          string         `json:"provider,omitempty"`
	ProviderMessageID string         `json:"provider_message_id,omitempty"`
	Attempts          int            `json:"attempts"`
	Error             string         `json:"error,omitempty"`
	CreatedAt         time.Time      `json:"created_at"`
	UpdatedAt         time.Time      `json:"updated_at"`
}

// Store persists notification records, delivery attempts, and idempotency keys.
// Implementations: PostgresStore (production) and MemoryStore (dev/tests).
type Store interface {
	Save(ctx context.Context, rec NotificationRecord) error
	RecordAttempt(ctx context.Context, attempt DeliveryAttempt) error
	GetByID(ctx context.Context, id string) (domain.SendResult, bool, error)
	GetByIdempotencyKey(ctx context.Context, key string) (domain.SendResult, bool, error)
	List(ctx context.Context, filter ListFilter) ([]NotificationSummary, error)
	Ping(ctx context.Context) error
}

type storeEntry struct {
	record    NotificationRecord
	expiresAt time.Time
}

// MemoryStore is a concurrency-safe in-memory store with TTL expiration.
type MemoryStore struct {
	mu      sync.RWMutex
	ttl     time.Duration
	byID    map[string]storeEntry
	byIdemp map[string]string // idempotencyKey -> notificationID
}

func NewMemoryStore(ttl time.Duration) *MemoryStore {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return &MemoryStore{
		ttl:     ttl,
		byID:    make(map[string]storeEntry),
		byIdemp: make(map[string]string),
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

func (s *MemoryStore) RecordAttempt(_ context.Context, _ DeliveryAttempt) error {
	return nil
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

func (s *MemoryStore) Ping(_ context.Context) error {
	return nil
}
