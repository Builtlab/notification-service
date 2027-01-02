package configstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	CategoryEmailProviders = "email_providers"
	CategoryFCMProviders   = "fcm_providers"
	CategoryDelivery       = "delivery"
	MaskMarker             = "••••"
)

var (
	ErrCategoryNotFound = errors.New("configuration category not found")
	ErrItemNotFound     = errors.New("configuration item not found")
	ErrInvalidInput     = errors.New("invalid configuration input")
)

// Category groups related dynamic configuration records.
type Category struct {
	ID          string    `json:"id"`
	Code        string    `json:"code"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Item represents a single row in configuration_data.
type Item struct {
	ID           string         `json:"id"`
	CategoryID   string         `json:"category_id"`
	CategoryCode string         `json:"category_code"`
	Key          string         `json:"key"`
	Label        string         `json:"label,omitempty"`
	Value        map[string]any `json:"value"`
	IsSecret     bool           `json:"is_secret"`
	IsEnabled    bool           `json:"is_enabled"`
	Priority     int            `json:"priority"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
}

// UpsertItemInput defines parameters to create or update a configuration_data entry.
type UpsertItemInput struct {
	CategoryCode string         `json:"category_code"`
	Key          string         `json:"key"`
	Label        string         `json:"label"`
	Value        map[string]any `json:"value"`
	IsSecret     bool           `json:"is_secret"`
	IsEnabled    *bool          `json:"is_enabled,omitempty"`
	Priority     *int           `json:"priority,omitempty"`
}

// UpdateItemInput defines mutable fields when updating an existing configuration_data row by ID.
type UpdateItemInput struct {
	Label     *string        `json:"label,omitempty"`
	Value     map[string]any `json:"value,omitempty"`
	IsSecret  *bool          `json:"is_secret,omitempty"`
	IsEnabled *bool          `json:"is_enabled,omitempty"`
	Priority  *int           `json:"priority,omitempty"`
}

// Store persists configuration_category and configuration_data records.
type Store interface {
	ListCategories(ctx context.Context) ([]Category, error)
	UpsertCategory(ctx context.Context, cat Category) (Category, error)
	ListItems(ctx context.Context, categoryCode string) ([]Item, error)
	GetItem(ctx context.Context, id string) (Item, bool, error)
	UpsertItem(ctx context.Context, in UpsertItemInput) (Item, error)
	UpdateItem(ctx context.Context, id string, in UpdateItemInput) (Item, error)
	DeleteItem(ctx context.Context, id string) (bool, error)
}

func NewID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b))
}

// IsSensitiveField reports whether a JSON field key holds a secret value.
func IsSensitiveField(field string) bool {
	k := strings.ToLower(strings.TrimSpace(field))
	return strings.Contains(k, "key") ||
		strings.Contains(k, "secret") ||
		strings.Contains(k, "token") ||
		strings.Contains(k, "password") ||
		strings.Contains(k, "service_account")
}

// MaskItem returns a copy of item with secret fields masked for safe API responses.
func MaskItem(in Item) Item {
	out := in
	if in.Value == nil {
		out.Value = map[string]any{}
		return out
	}
	masked := make(map[string]any, len(in.Value))
	for k, v := range in.Value {
		if (in.IsSecret || IsSensitiveField(k)) && v != nil {
			if s, ok := v.(string); ok && s != "" {
				masked[k] = maskString(s)
				continue
			}
		}
		masked[k] = v
	}
	out.Value = masked
	return out
}

func maskString(s string) string {
	if len(s) <= 6 {
		return MaskMarker
	}
	return s[:4] + MaskMarker + s[len(s)-2:]
}

// MergeSecrets merges incoming value fields onto existing stored values, preserving
// any secret field that was omitted, left blank, or sent back masked.
func MergeSecrets(existing, incoming map[string]any, isSecret bool) map[string]any {
	out := make(map[string]any, len(existing)+len(incoming))
	for k, v := range existing {
		out[k] = v
	}
	for k, v := range incoming {
		if isSecret || IsSensitiveField(k) {
			if s, ok := v.(string); ok {
				trimmed := strings.TrimSpace(s)
				if trimmed == "" || strings.Contains(trimmed, MaskMarker) {
					continue
				}
				out[k] = trimmed
				continue
			}
		}
		out[k] = v
	}
	return out
}

// MemoryStore is a thread-safe in-memory implementation of Store for tests and zero-DB dev.
type MemoryStore struct {
	mu         sync.RWMutex
	categories map[string]Category // code -> Category
	items      map[string]Item     // id -> Item
}

func NewMemoryStore() *MemoryStore {
	now := time.Now().UTC()
	return &MemoryStore{
		categories: map[string]Category{
			CategoryEmailProviders: {
				ID:          "cat_email_providers",
				Code:        CategoryEmailProviders,
				Name:        "Email Providers",
				Description: "Ordered email delivery providers and credentials for automatic failover.",
				CreatedAt:   now,
				UpdatedAt:   now,
			},
			CategoryFCMProviders: {
				ID:          "cat_fcm_providers",
				Code:        CategoryFCMProviders,
				Name:        "FCM Push Providers",
				Description: "Firebase Cloud Messaging HTTP v1 service account credentials (global or per app_id).",
				CreatedAt:   now,
				UpdatedAt:   now,
			},
			CategoryDelivery: {
				ID:          "cat_delivery",
				Code:        CategoryDelivery,
				Name:        "Delivery Settings",
				Description: "General delivery and rate limit overrides.",
				CreatedAt:   now,
				UpdatedAt:   now,
			},
		},
		items: make(map[string]Item),
	}
}

func (s *MemoryStore) ListCategories(_ context.Context) ([]Category, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Category, 0, len(s.categories))
	for _, c := range s.categories {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Code < out[j].Code })
	return out, nil
}

func (s *MemoryStore) UpsertCategory(_ context.Context, cat Category) (Category, error) {
	cat.Code = strings.ToLower(strings.TrimSpace(cat.Code))
	cat.Name = strings.TrimSpace(cat.Name)
	if cat.Code == "" || cat.Name == "" {
		return Category{}, fmt.Errorf("%w: code and name are required", ErrInvalidInput)
	}
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.categories[cat.Code]; ok {
		existing.Name = cat.Name
		existing.Description = strings.TrimSpace(cat.Description)
		existing.UpdatedAt = now
		s.categories[cat.Code] = existing
		return existing, nil
	}
	if cat.ID == "" {
		cat.ID = NewID("cat")
	}
	cat.Description = strings.TrimSpace(cat.Description)
	cat.CreatedAt = now
	cat.UpdatedAt = now
	s.categories[cat.Code] = cat
	return cat, nil
}

func (s *MemoryStore) ListItems(_ context.Context, categoryCode string) ([]Item, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	code := strings.ToLower(strings.TrimSpace(categoryCode))
	out := make([]Item, 0, len(s.items))
	for _, it := range s.items {
		if code != "" && it.CategoryCode != code {
			continue
		}
		out = append(out, it)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Priority != out[j].Priority {
			return out[i].Priority < out[j].Priority
		}
		return out[i].Key < out[j].Key
	})
	return out, nil
}

func (s *MemoryStore) GetItem(_ context.Context, id string) (Item, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	it, ok := s.items[id]
	return it, ok, nil
}

func (s *MemoryStore) UpsertItem(_ context.Context, in UpsertItemInput) (Item, error) {
	code := strings.ToLower(strings.TrimSpace(in.CategoryCode))
	key := strings.ToLower(strings.TrimSpace(in.Key))
	if code == "" || key == "" {
		return Item{}, fmt.Errorf("%w: category_code and key are required", ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	cat, ok := s.categories[code]
	if !ok {
		return Item{}, fmt.Errorf("%w: %s", ErrCategoryNotFound, code)
	}

	now := time.Now().UTC()
	for id, existing := range s.items {
		if existing.CategoryID == cat.ID && existing.Key == key {
			if strings.TrimSpace(in.Label) != "" {
				existing.Label = strings.TrimSpace(in.Label)
			}
			existing.IsSecret = in.IsSecret
			existing.Value = MergeSecrets(existing.Value, in.Value, in.IsSecret)
			if in.IsEnabled != nil {
				existing.IsEnabled = *in.IsEnabled
			}
			if in.Priority != nil {
				existing.Priority = *in.Priority
			}
			existing.UpdatedAt = now
			s.items[id] = existing
			return existing, nil
		}
	}

	enabled := true
	if in.IsEnabled != nil {
		enabled = *in.IsEnabled
	}
	priority := 100
	if in.Priority != nil {
		priority = *in.Priority
	}
	val := in.Value
	if val == nil {
		val = map[string]any{}
	}
	item := Item{
		ID:           NewID("cfg"),
		CategoryID:   cat.ID,
		CategoryCode: cat.Code,
		Key:          key,
		Label:        strings.TrimSpace(in.Label),
		Value:        val,
		IsSecret:     in.IsSecret,
		IsEnabled:    enabled,
		Priority:     priority,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	s.items[item.ID] = item
	return item, nil
}

func (s *MemoryStore) UpdateItem(_ context.Context, id string, in UpdateItemInput) (Item, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, ok := s.items[id]
	if !ok {
		return Item{}, ErrItemNotFound
	}
	if in.Label != nil {
		existing.Label = strings.TrimSpace(*in.Label)
	}
	if in.IsSecret != nil {
		existing.IsSecret = *in.IsSecret
	}
	if in.Value != nil {
		existing.Value = MergeSecrets(existing.Value, in.Value, existing.IsSecret)
	}
	if in.IsEnabled != nil {
		existing.IsEnabled = *in.IsEnabled
	}
	if in.Priority != nil {
		existing.Priority = *in.Priority
	}
	existing.UpdatedAt = time.Now().UTC()
	s.items[id] = existing
	return existing, nil
}

func (s *MemoryStore) DeleteItem(_ context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.items[id]; !ok {
		return false, nil
	}
	delete(s.items, id)
	return true, nil
}
