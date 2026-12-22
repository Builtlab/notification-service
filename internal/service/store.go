package service

import (
	"sync"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// Store persists notification delivery states and idempotency keys.
// Default implementation is MemoryStore; swap with Postgres/Redis for multi-replica deployments.
type Store interface {
	Save(res domain.SendResult, idempotencyKey string)
	GetByID(id string) (domain.SendResult, bool)
	GetByIdempotencyKey(key string) (domain.SendResult, bool)
}

type storeEntry struct {
	result    domain.SendResult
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

func (s *MemoryStore) Save(res domain.SendResult, idempotencyKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	s.byID[res.NotificationID] = storeEntry{
		result:    res,
		expiresAt: now.Add(s.ttl),
	}
	if idempotencyKey != "" {
		s.byIdemp[idempotencyKey] = res.NotificationID
	}
}

func (s *MemoryStore) GetByID(id string) (domain.SendResult, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.byID[id]
	if !ok || time.Now().UTC().After(entry.expiresAt) {
		return domain.SendResult{}, false
	}
	return entry.result, true
}

func (s *MemoryStore) GetByIdempotencyKey(key string) (domain.SendResult, bool) {
	if key == "" {
		return domain.SendResult{}, false
	}
	s.mu.RLock()
	id, ok := s.byIdemp[key]
	if !ok {
		s.mu.RUnlock()
		return domain.SendResult{}, false
	}
	entry, ok := s.byID[id]
	s.mu.RUnlock()
	if !ok || time.Now().UTC().After(entry.expiresAt) {
		return domain.SendResult{}, false
	}
	return entry.result, true
}
