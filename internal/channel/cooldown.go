package channel

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// ProviderCooldown represents an active circuit-breaker lock on a provider.
type ProviderCooldown struct {
	Provider string    `json:"provider"`
	Until    time.Time `json:"until"`
	Reason   string    `json:"reason,omitempty"`
}

// CooldownStore persists provider circuit-breaker cooldowns across hot-reloads and restarts.
type CooldownStore interface {
	GetCooldown(ctx context.Context, provider string) (ProviderCooldown, bool)
	SetCooldown(ctx context.Context, provider string, until time.Time, reason string) error
	ClearCooldown(ctx context.Context, provider string) error
	ListCooldowns(ctx context.Context) []ProviderCooldown
}

// NextUTCMidnight returns 00:05:00 UTC of the next calendar day (a 5-minute buffer past
// midnight so provider UTC daily quota counters have definitely rolled over).
func NextUTCMidnight(now time.Time) time.Time {
	u := now.UTC()
	return time.Date(u.Year(), u.Month(), u.Day()+1, 0, 5, 0, 0, time.UTC)
}

// MemoryCooldownStore stores provider cooldowns in-process (shared across hot-reloads).
type MemoryCooldownStore struct {
	mu    sync.RWMutex
	items map[string]ProviderCooldown
	nowFn func() time.Time
}

func NewMemoryCooldownStore() *MemoryCooldownStore {
	return &MemoryCooldownStore{
		items: make(map[string]ProviderCooldown),
		nowFn: time.Now,
	}
}

func (m *MemoryCooldownStore) now() time.Time {
	if m.nowFn != nil {
		return m.nowFn()
	}
	return time.Now()
}

func (m *MemoryCooldownStore) GetCooldown(_ context.Context, provider string) (ProviderCooldown, bool) {
	m.mu.RLock()
	cd, ok := m.items[provider]
	m.mu.RUnlock()
	if !ok || !m.now().Before(cd.Until) {
		return ProviderCooldown{}, false
	}
	return cd, true
}

func (m *MemoryCooldownStore) SetCooldown(_ context.Context, provider string, until time.Time, reason string) error {
	m.mu.Lock()
	m.items[provider] = ProviderCooldown{
		Provider: provider,
		Until:    until.UTC(),
		Reason:   reason,
	}
	m.mu.Unlock()
	return nil
}

func (m *MemoryCooldownStore) ClearCooldown(_ context.Context, provider string) error {
	m.mu.Lock()
	delete(m.items, provider)
	m.mu.Unlock()
	return nil
}

func (m *MemoryCooldownStore) ListCooldowns(_ context.Context) []ProviderCooldown {
	now := m.now()
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ProviderCooldown, 0, len(m.items))
	for _, cd := range m.items {
		if now.Before(cd.Until) {
			out = append(out, cd)
		}
	}
	return out
}

// RedisCooldownStore persists provider cooldowns in Redis with automatic TTL expiry,
// with a local in-memory fallback mirror so transient Redis blips never break failover.
type RedisCooldownStore struct {
	client *redis.Client
	prefix string
	log    *slog.Logger
	mem    *MemoryCooldownStore
}

func NewRedisCooldownStore(client *redis.Client, prefix string, log *slog.Logger) *RedisCooldownStore {
	if prefix == "" {
		prefix = "ntf:cb:provider:"
	}
	if log == nil {
		log = slog.Default()
	}
	return &RedisCooldownStore{
		client: client,
		prefix: prefix,
		log:    log,
		mem:    NewMemoryCooldownStore(),
	}
}

func (r *RedisCooldownStore) key(provider string) string {
	return r.prefix + strings.TrimSpace(provider)
}

func (r *RedisCooldownStore) GetCooldown(ctx context.Context, provider string) (ProviderCooldown, bool) {
	if r.client == nil {
		return r.mem.GetCooldown(ctx, provider)
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	raw, err := r.client.Get(rctx, r.key(provider)).Result()
	if err == redis.Nil {
		_ = r.mem.ClearCooldown(ctx, provider)
		return ProviderCooldown{}, false
	}
	if err != nil {
		r.log.Warn("redis cooldown get failed, falling back to memory", "provider", provider, "error", err)
		return r.mem.GetCooldown(ctx, provider)
	}

	var cd ProviderCooldown
	if err := json.Unmarshal([]byte(raw), &cd); err != nil {
		return ProviderCooldown{}, false
	}
	if cd.Provider == "" {
		cd.Provider = provider
	}
	if !time.Now().Before(cd.Until) {
		return ProviderCooldown{}, false
	}
	_ = r.mem.SetCooldown(ctx, provider, cd.Until, cd.Reason)
	return cd, true
}

func (r *RedisCooldownStore) SetCooldown(ctx context.Context, provider string, until time.Time, reason string) error {
	_ = r.mem.SetCooldown(ctx, provider, until, reason)
	if r.client == nil {
		return nil
	}
	ttl := time.Until(until)
	if ttl <= 0 {
		return nil
	}
	if ttl < time.Second {
		ttl = time.Second
	}
	payload, err := json.Marshal(ProviderCooldown{
		Provider: provider,
		Until:    until.UTC(),
		Reason:   reason,
	})
	if err != nil {
		return err
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := r.client.Set(rctx, r.key(provider), payload, ttl).Err(); err != nil {
		r.log.Warn("redis cooldown set failed", "provider", provider, "error", err)
		return err
	}
	return nil
}

func (r *RedisCooldownStore) ClearCooldown(ctx context.Context, provider string) error {
	_ = r.mem.ClearCooldown(ctx, provider)
	if r.client == nil {
		return nil
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := r.client.Del(rctx, r.key(provider)).Err(); err != nil {
		r.log.Warn("redis cooldown delete failed", "provider", provider, "error", err)
		return err
	}
	return nil
}

func (r *RedisCooldownStore) ListCooldowns(ctx context.Context) []ProviderCooldown {
	if r.client == nil {
		return r.mem.ListCooldowns(ctx)
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var (
		keys   []string
		cursor uint64
	)
	for {
		batch, next, err := r.client.Scan(rctx, cursor, r.prefix+"*", 50).Result()
		if err != nil {
			r.log.Warn("redis cooldown scan failed, falling back to memory", "error", err)
			return r.mem.ListCooldowns(ctx)
		}
		keys = append(keys, batch...)
		cursor = next
		if cursor == 0 {
			break
		}
	}
	if len(keys) == 0 {
		return []ProviderCooldown{}
	}

	vals, err := r.client.MGet(rctx, keys...).Result()
	if err != nil {
		return r.mem.ListCooldowns(ctx)
	}
	now := time.Now()
	out := make([]ProviderCooldown, 0, len(vals))
	for _, v := range vals {
		raw, ok := v.(string)
		if !ok || raw == "" {
			continue
		}
		var cd ProviderCooldown
		if err := json.Unmarshal([]byte(raw), &cd); err == nil && now.Before(cd.Until) {
			out = append(out, cd)
		}
	}
	return out
}
