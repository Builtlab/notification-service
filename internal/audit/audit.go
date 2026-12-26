package audit

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	ActionNotificationSend      = "notification.send"
	ActionNotificationBatchSend = "notification.batch_send"
	ActionNotificationRetry     = "notification.retry"
	ActionNotificationList      = "notification.list"
	ActionNotificationGet       = "notification.get"
	ActionTemplateUpsert        = "template.upsert"
	ActionTemplateUpdate        = "template.update"
	ActionTemplateDelete        = "template.delete"
	ActionTemplateList          = "template.list"
	ActionTemplateGet           = "template.get"
	ActionTemplatePreview       = "template.preview"
	ActionChannelList           = "channel.list"
	ActionAuditList             = "audit.list"
	ActionAPIRequest            = "api.request"

	ResourceNotification = "notification"
	ResourceTemplate     = "template"
	ResourceChannel      = "channel"
	ResourceAuditLog     = "audit_log"
	ResourceAPI          = "api"

	OutcomeSuccess = "success"
	OutcomeFailure = "failure"
)

type requestMetaKey struct{}

// RequestMeta carries caller attribution from the HTTP layer down to transactional DB stores
// so writes can atomically insert data + audit_logs in the same PostgreSQL transaction.
type RequestMeta struct {
	mu           sync.RWMutex
	RequestID    string
	TraceID      string
	ActorAppID   string
	ActorKeyHash string
	ActorIP      string
	recorded     atomic.Bool
}

// SetActorKeyHash safely sets the hashed API key fingerprint on RequestMeta.
func (m *RequestMeta) SetActorKeyHash(hash string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.ActorKeyHash = hash
	m.mu.Unlock()
}

// SetActorAppID safely updates the actor app ID if not already set.
func (m *RequestMeta) SetActorAppID(appID string) {
	if m == nil || strings.TrimSpace(appID) == "" {
		return
	}
	m.mu.Lock()
	if m.ActorAppID == "" {
		m.ActorAppID = strings.TrimSpace(appID)
	}
	m.mu.Unlock()
}

// Snapshot returns a concurrency-safe copy of attribution fields.
func (m *RequestMeta) Snapshot() (reqID, traceID, appID, keyHash, ip string) {
	if m == nil {
		return "", "", "", "", ""
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.RequestID, m.TraceID, m.ActorAppID, m.ActorKeyHash, m.ActorIP
}

// MarkRecorded marks this request as already audited (e.g. by a committed DB transaction).
func (m *RequestMeta) MarkRecorded() {
	if m != nil {
		m.recorded.Store(true)
	}
}

// IsRecorded reports whether an audit log entry has already been persisted for this request.
func (m *RequestMeta) IsRecorded() bool {
	return m != nil && m.recorded.Load()
}

// WithRequestMeta attaches RequestMeta to ctx.
func WithRequestMeta(ctx context.Context, meta *RequestMeta) context.Context {
	return context.WithValue(ctx, requestMetaKey{}, meta)
}

// RequestMetaFromContext extracts RequestMeta from ctx, if present.
func RequestMetaFromContext(ctx context.Context) *RequestMeta {
	if v, ok := ctx.Value(requestMetaKey{}).(*RequestMeta); ok {
		return v
	}
	return nil
}

// NewAuditID generates a unique audit log identifier.
func NewAuditID() string {
	return newAuditID()
}

// Entry represents a single immutable audit log event.
// Never store raw API keys, passwords, or full template HTML bodies in Details.
type Entry struct {
	ID           string         `json:"id"`
	RequestID    string         `json:"request_id,omitempty"`
	TraceID      string         `json:"trace_id,omitempty"`
	ActorAppID   string         `json:"actor_app_id,omitempty"`
	ActorKeyHash string         `json:"actor_key_hash,omitempty"`
	ActorIP      string         `json:"actor_ip,omitempty"`
	Action       string         `json:"action"`
	ResourceType string         `json:"resource_type"`
	ResourceID   string         `json:"resource_id,omitempty"`
	Outcome      string         `json:"outcome"`
	StatusCode   int            `json:"status_code,omitempty"`
	Error        string         `json:"error,omitempty"`
	Details      map[string]any `json:"details,omitempty"`
	CreatedAt    time.Time      `json:"created_at"`
}

// Filter scopes audit log queries.
type Filter struct {
	TraceID      string
	Action       string
	ActorAppID   string
	ResourceType string
	ResourceID   string
	Outcome      string
	Limit        int
	Offset       int
}

// Store persists and queries immutable audit log entries.
type Store interface {
	Record(ctx context.Context, entry Entry) error
	List(ctx context.Context, filter Filter) ([]Entry, error)
}

// Logger wraps a Store with safe best-effort recording so an audit write error
// is logged but never fails a notification delivery.
type Logger struct {
	store Store
	log   *slog.Logger
}

// NewLogger creates an audit Logger backed by store.
func NewLogger(store Store, log *slog.Logger) *Logger {
	if store == nil {
		store = NewMemoryStore()
	}
	if log == nil {
		log = slog.Default()
	}
	return &Logger{store: store, log: log}
}

// Record persists an audit entry, populating ID and CreatedAt when absent.
func (l *Logger) Record(ctx context.Context, e Entry) {
	if l == nil {
		return
	}
	if e.ID == "" {
		e.ID = newAuditID()
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	if err := l.store.Record(ctx, e); err != nil {
		l.log.Warn("failed to record audit log",
			"audit_id", e.ID,
			"action", e.Action,
			"resource_id", e.ResourceID,
			"error", err,
		)
	}
}

// List queries persisted audit logs matching filter.
func (l *Logger) List(ctx context.Context, f Filter) ([]Entry, error) {
	if l == nil {
		return []Entry{}, nil
	}
	return l.store.List(ctx, f)
}

// HashAPIKey returns a non-reversible short fingerprint of an API key for audit attribution.
func HashAPIKey(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(raw))
	return "key_" + hex.EncodeToString(sum[:6])
}

func newAuditID() string {
	b := make([]byte, 10)
	_, _ = rand.Read(b)
	return fmt.Sprintf("aud_%s", hex.EncodeToString(b))
}

// MemoryStore is an in-memory audit.Store for local development and tests.
type MemoryStore struct {
	mu      sync.RWMutex
	entries []Entry
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		entries: make([]Entry, 0, 128),
	}
}

func (s *MemoryStore) Record(_ context.Context, entry Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, entry)
	return nil
}

func (s *MemoryStore) List(_ context.Context, f Filter) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	filtered := make([]Entry, 0, len(s.entries))
	for _, e := range s.entries {
		if f.TraceID != "" && e.TraceID != f.TraceID {
			continue
		}
		if f.Action != "" && e.Action != f.Action {
			continue
		}
		if f.ActorAppID != "" && e.ActorAppID != f.ActorAppID {
			continue
		}
		if f.ResourceType != "" && e.ResourceType != f.ResourceType {
			continue
		}
		if f.ResourceID != "" && e.ResourceID != f.ResourceID {
			continue
		}
		if f.Outcome != "" && e.Outcome != f.Outcome {
			continue
		}
		filtered = append(filtered, e)
	}

	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i].CreatedAt.After(filtered[j].CreatedAt)
	})

	if f.Offset >= len(filtered) {
		return []Entry{}, nil
	}
	filtered = filtered[f.Offset:]
	limit := f.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if len(filtered) > limit {
		filtered = filtered[:limit]
	}
	return filtered, nil
}
