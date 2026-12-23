package apikey

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrKeyNotFound = errors.New("api key not found")
	ErrInvalidKey  = errors.New("invalid api key input")
)

var DefaultScopes = []string{"notifications:send", "templates:read", "templates:write"}

// ServiceKey represents a per-service API key record (never contains the plaintext secret).
type ServiceKey struct {
	ID               string     `json:"id"`
	AppID            string     `json:"app_id"`
	Name             string     `json:"name,omitempty"`
	KeyPrefix        string     `json:"key_prefix"`
	KeyHash          string     `json:"-"` // never serialize hash
	Scopes           []string   `json:"scopes"`
	DefaultFrom      string     `json:"default_from,omitempty"`
	DefaultFromName  string     `json:"default_from_name,omitempty"`
	AllowedFromNames []string   `json:"allowed_from_names,omitempty"`
	RateLimitRPS     *float64   `json:"rate_limit_rps,omitempty"`
	RateLimitBurst   *int       `json:"rate_limit_burst,omitempty"`
	ExpiresAt        *time.Time `json:"expires_at,omitempty"`
	RevokedAt        *time.Time `json:"revoked_at,omitempty"`
	LastUsedAt       *time.Time `json:"last_used_at,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

// ResolveSender applies the key's default_from / default_from_name and enforces allowed_from_names if configured.
func (k ServiceKey) ResolveSender(reqFrom, reqFromName string) (from, fromName string, err error) {
	from = strings.TrimSpace(reqFrom)
	if from == "" {
		from = k.DefaultFrom
	}
	fromName = strings.TrimSpace(reqFromName)
	if fromName == "" {
		fromName = k.DefaultFromName
	}
	if len(k.AllowedFromNames) > 0 && fromName != "" {
		allowed := false
		for _, candidate := range k.AllowedFromNames {
			if candidate == fromName {
				allowed = true
				break
			}
		}
		if !allowed {
			return "", "", fmt.Errorf("from_name %q is not permitted for this API key (allowed: %v)", fromName, k.AllowedFromNames)
		}
	}
	return from, fromName, nil
}

// IsActive reports whether the key is neither revoked nor expired.
func (k ServiceKey) IsActive(now time.Time) bool {
	if k.RevokedAt != nil {
		return false
	}
	if k.ExpiresAt != nil && now.After(*k.ExpiresAt) {
		return false
	}
	return true
}

// CreateInput defines parameters for registering a new service API key.
type CreateInput struct {
	AppID            string     `json:"app_id"`
	Name             string     `json:"name,omitempty"`
	Scopes           []string   `json:"scopes,omitempty"`
	DefaultFrom      string     `json:"default_from,omitempty"`
	DefaultFromName  string     `json:"default_from_name,omitempty"`
	AllowedFromNames []string   `json:"allowed_from_names,omitempty"`
	RateLimitRPS     *float64   `json:"rate_limit_rps,omitempty"`
	RateLimitBurst   *int       `json:"rate_limit_burst,omitempty"`
	ExpiresAt        *time.Time `json:"expires_at,omitempty"`
}

// UpdateInput defines mutable metadata for an existing service API key.
type UpdateInput struct {
	Name             string     `json:"name,omitempty"`
	Scopes           []string   `json:"scopes,omitempty"`
	DefaultFrom      string     `json:"default_from,omitempty"`
	DefaultFromName  string     `json:"default_from_name,omitempty"`
	AllowedFromNames []string   `json:"allowed_from_names,omitempty"`
	RateLimitRPS     *float64   `json:"rate_limit_rps,omitempty"`
	RateLimitBurst   *int       `json:"rate_limit_burst,omitempty"`
	ExpiresAt        *time.Time `json:"expires_at,omitempty"`
}

// CreateResult returns the persisted ServiceKey alongside the one-time PlaintextKey.
type CreateResult struct {
	Key          ServiceKey `json:"key"`
	PlaintextKey string     `json:"plaintext_key"`
}

// Store persists service API keys.
type Store interface {
	Create(ctx context.Context, k ServiceKey) (ServiceKey, error)
	FindByHash(ctx context.Context, keyHash string) (ServiceKey, bool, error)
	GetByID(ctx context.Context, id string) (ServiceKey, bool, error)
	List(ctx context.Context, appID string) ([]ServiceKey, error)
	Update(ctx context.Context, id string, in UpdateInput) (ServiceKey, error)
	Revoke(ctx context.Context, id string, at time.Time) (ServiceKey, error)
	TouchLastUsed(ctx context.Context, id string, at time.Time) error
}

type cacheEntry struct {
	key       ServiceKey
	expiresAt time.Time
}

// Manager handles key generation, SHA-256 hashing, verification caching, rotation, and revocation.
type Manager struct {
	store       Store
	cacheTTL    time.Duration
	sharedCache Cache

	mu    sync.RWMutex
	cache map[string]cacheEntry // local fallback cache: keyHash -> cacheEntry
}

// NewManager creates an API key Manager backed by store.
func NewManager(store Store) *Manager {
	if store == nil {
		store = NewMemoryStore()
	}
	return &Manager{
		store:    store,
		cacheTTL: 30 * time.Second,
		cache:    make(map[string]cacheEntry),
	}
}

// SetCache attaches an external shared cache (e.g. RedisCache) for multi-replica invalidation.
func (m *Manager) SetCache(c Cache) {
	m.mu.Lock()
	m.sharedCache = c
	m.mu.Unlock()
}

// Create registers a new API key bound to in.AppID and returns the plaintext key once.
func (m *Manager) Create(ctx context.Context, in CreateInput) (CreateResult, error) {
	appID := strings.TrimSpace(in.AppID)
	if appID == "" {
		return CreateResult{}, fmt.Errorf("%w: app_id is required", ErrInvalidKey)
	}
	if err := validateRateLimit(in.RateLimitRPS, in.RateLimitBurst); err != nil {
		return CreateResult{}, err
	}
	scopes := normalizeScopes(in.Scopes)
	defaultFrom := strings.TrimSpace(in.DefaultFrom)
	defaultFromName := strings.TrimSpace(in.DefaultFromName)
	allowedFromNames := normalizeFromNames(in.AllowedFromNames, defaultFromName)

	plaintext, prefix, hash := generateKey()
	now := time.Now().UTC()
	rec := ServiceKey{
		ID:               newKeyID(),
		AppID:            appID,
		Name:             strings.TrimSpace(in.Name),
		KeyPrefix:        prefix,
		KeyHash:          hash,
		Scopes:           scopes,
		DefaultFrom:      defaultFrom,
		DefaultFromName:  defaultFromName,
		AllowedFromNames: allowedFromNames,
		RateLimitRPS:     in.RateLimitRPS,
		RateLimitBurst:   in.RateLimitBurst,
		ExpiresAt:        in.ExpiresAt,
		CreatedAt:        now,
		UpdatedAt:        now,
	}

	saved, err := m.store.Create(ctx, rec)
	if err != nil {
		return CreateResult{}, err
	}
	return CreateResult{Key: saved, PlaintextKey: plaintext}, nil
}

// GetByID fetches metadata for a key by ID.
func (m *Manager) GetByID(ctx context.Context, id string) (ServiceKey, error) {
	k, ok, err := m.store.GetByID(ctx, id)
	if err != nil {
		return ServiceKey{}, err
	}
	if !ok {
		return ServiceKey{}, ErrKeyNotFound
	}
	return k, nil
}

// List returns all keys, optionally filtered by appID.
func (m *Manager) List(ctx context.Context, appID string) ([]ServiceKey, error) {
	return m.store.List(ctx, strings.TrimSpace(appID))
}

// Update modifies a key's name, scopes, rate limits, or expiration and invalidates its cache entry.
func (m *Manager) Update(ctx context.Context, id string, in UpdateInput) (ServiceKey, error) {
	if err := validateRateLimit(in.RateLimitRPS, in.RateLimitBurst); err != nil {
		return ServiceKey{}, err
	}
	if len(in.Scopes) > 0 {
		in.Scopes = normalizeScopes(in.Scopes)
	}
	in.DefaultFrom = strings.TrimSpace(in.DefaultFrom)
	in.DefaultFromName = strings.TrimSpace(in.DefaultFromName)
	if len(in.AllowedFromNames) > 0 {
		in.AllowedFromNames = normalizeFromNames(in.AllowedFromNames, in.DefaultFromName)
	}
	updated, err := m.store.Update(ctx, id, in)
	if err != nil {
		return ServiceKey{}, err
	}
	m.evictHash(ctx, updated.KeyHash)
	return updated, nil
}

// Revoke immediately revokes a key and evicts it from cache.
func (m *Manager) Revoke(ctx context.Context, id string) (ServiceKey, error) {
	revoked, err := m.store.Revoke(ctx, id, time.Now().UTC())
	if err != nil {
		return ServiceKey{}, err
	}
	m.evictHash(ctx, revoked.KeyHash)
	return revoked, nil
}

// Rotate creates a new key with the same app_id, name, scopes, and expiration, and revokes the old key.
func (m *Manager) Rotate(ctx context.Context, id string) (CreateResult, error) {
	oldKey, err := m.GetByID(ctx, id)
	if err != nil {
		return CreateResult{}, err
	}

	created, err := m.Create(ctx, CreateInput{
		AppID:            oldKey.AppID,
		Name:             oldKey.Name,
		Scopes:           oldKey.Scopes,
		DefaultFrom:      oldKey.DefaultFrom,
		DefaultFromName:  oldKey.DefaultFromName,
		AllowedFromNames: oldKey.AllowedFromNames,
		RateLimitRPS:     oldKey.RateLimitRPS,
		RateLimitBurst:   oldKey.RateLimitBurst,
		ExpiresAt:        oldKey.ExpiresAt,
	})
	if err != nil {
		return CreateResult{}, err
	}

	if _, err := m.Revoke(ctx, oldKey.ID); err != nil {
		return CreateResult{}, err
	}
	return created, nil
}

// Verify checks a raw API key against the cache/store and returns the active ServiceKey.
func (m *Manager) Verify(ctx context.Context, rawKey string) (ServiceKey, bool) {
	rawKey = strings.TrimSpace(rawKey)
	if rawKey == "" {
		return ServiceKey{}, false
	}

	hash := HashKey(rawKey)
	now := time.Now().UTC()

	m.mu.RLock()
	shared := m.sharedCache
	m.mu.RUnlock()

	if shared != nil {
		if cached, ok := shared.Get(ctx, hash); ok {
			return cached, cached.IsActive(now)
		}
	} else {
		m.mu.RLock()
		entry, ok := m.cache[hash]
		m.mu.RUnlock()
		if ok && now.Before(entry.expiresAt) {
			return entry.key, entry.key.IsActive(now)
		}
	}

	k, found, err := m.store.FindByHash(ctx, hash)
	if err != nil || !found {
		return ServiceKey{}, false
	}

	if shared != nil {
		shared.Set(ctx, hash, k, m.cacheTTL)
	} else {
		m.mu.Lock()
		m.cache[hash] = cacheEntry{key: k, expiresAt: now.Add(m.cacheTTL)}
		m.mu.Unlock()
	}

	if !k.IsActive(now) {
		return ServiceKey{}, false
	}

	// Best-effort async touch of last_used_at.
	go func(keyID string) {
		touchCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = m.store.TouchLastUsed(touchCtx, keyID, time.Now().UTC())
	}(k.ID)

	return k, true
}

func (m *Manager) evictHash(ctx context.Context, hash string) {
	if hash == "" {
		return
	}
	m.mu.Lock()
	shared := m.sharedCache
	delete(m.cache, hash)
	m.mu.Unlock()
	if shared != nil {
		shared.Delete(ctx, hash)
	}
}

// HashKey computes the full SHA-256 hex digest of a raw API key.
func HashKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func generateKey() (plaintext, prefix, hash string) {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	secret := hex.EncodeToString(b)
	plaintext = "ntf_live_" + secret
	prefix = plaintext[:15] // "ntf_live_" + 6 hex chars
	hash = HashKey(plaintext)
	return plaintext, prefix, hash
}

func newKeyID() string {
	b := make([]byte, 10)
	_, _ = rand.Read(b)
	return "key_" + hex.EncodeToString(b)
}

func validateRateLimit(rps *float64, burst *int) error {
	if rps != nil && *rps < 0 {
		return fmt.Errorf("%w: rate_limit_rps must be >= 0", ErrInvalidKey)
	}
	if burst != nil && *burst < 0 {
		return fmt.Errorf("%w: rate_limit_burst must be >= 0", ErrInvalidKey)
	}
	return nil
}

func normalizeFromNames(names []string, defaultName string) []string {
	if len(names) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(names)+1)
	out := make([]string, 0, len(names)+1)
	if defaultName != "" {
		seen[defaultName] = struct{}{}
		out = append(out, defaultName)
	}
	for _, n := range names {
		if trimmed := strings.TrimSpace(n); trimmed != "" {
			if _, ok := seen[trimmed]; !ok {
				seen[trimmed] = struct{}{}
				out = append(out, trimmed)
			}
		}
	}
	return out
}

func normalizeScopes(scopes []string) []string {
	if len(scopes) == 0 {
		out := make([]string, len(DefaultScopes))
		copy(out, DefaultScopes)
		return out
	}
	seen := make(map[string]struct{}, len(scopes))
	out := make([]string, 0, len(scopes))
	for _, s := range scopes {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			if _, ok := seen[trimmed]; !ok {
				seen[trimmed] = struct{}{}
				out = append(out, trimmed)
			}
		}
	}
	if len(out) == 0 {
		return normalizeScopes(nil)
	}
	return out
}

// MemoryStore is an in-memory Store for local development and tests.
type MemoryStore struct {
	mu     sync.RWMutex
	byID   map[string]ServiceKey
	byHash map[string]string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		byID:   make(map[string]ServiceKey),
		byHash: make(map[string]string),
	}
}

func (s *MemoryStore) Create(_ context.Context, k ServiceKey) (ServiceKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byID[k.ID] = k
	s.byHash[k.KeyHash] = k.ID
	return k, nil
}

func (s *MemoryStore) FindByHash(_ context.Context, hash string) (ServiceKey, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.byHash[hash]
	if !ok {
		return ServiceKey{}, false, nil
	}
	k, ok := s.byID[id]
	return k, ok, nil
}

func (s *MemoryStore) GetByID(_ context.Context, id string) (ServiceKey, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	k, ok := s.byID[id]
	return k, ok, nil
}

func (s *MemoryStore) List(_ context.Context, appID string) ([]ServiceKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ServiceKey, 0, len(s.byID))
	for _, k := range s.byID {
		if appID != "" && k.AppID != appID {
			continue
		}
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out, nil
}

func (s *MemoryStore) Update(_ context.Context, id string, in UpdateInput) (ServiceKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, ok := s.byID[id]
	if !ok {
		return ServiceKey{}, ErrKeyNotFound
	}
	if strings.TrimSpace(in.Name) != "" {
		k.Name = strings.TrimSpace(in.Name)
	}
	if len(in.Scopes) > 0 {
		k.Scopes = in.Scopes
	}
	if in.DefaultFrom != "" {
		k.DefaultFrom = in.DefaultFrom
	}
	if in.DefaultFromName != "" {
		k.DefaultFromName = in.DefaultFromName
	}
	if len(in.AllowedFromNames) > 0 {
		k.AllowedFromNames = in.AllowedFromNames
	}
	if in.RateLimitRPS != nil {
		k.RateLimitRPS = in.RateLimitRPS
	}
	if in.RateLimitBurst != nil {
		k.RateLimitBurst = in.RateLimitBurst
	}
	if in.ExpiresAt != nil {
		k.ExpiresAt = in.ExpiresAt
	}
	k.UpdatedAt = time.Now().UTC()
	s.byID[id] = k
	return k, nil
}

func (s *MemoryStore) Revoke(_ context.Context, id string, at time.Time) (ServiceKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, ok := s.byID[id]
	if !ok {
		return ServiceKey{}, ErrKeyNotFound
	}
	k.RevokedAt = &at
	k.UpdatedAt = at
	s.byID[id] = k
	return k, nil
}

func (s *MemoryStore) TouchLastUsed(_ context.Context, id string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if k, ok := s.byID[id]; ok {
		k.LastUsedAt = &at
		s.byID[id] = k
	}
	return nil
}
