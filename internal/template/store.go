package template

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

const (
	SharedAppID   = "shared"
	DefaultLocale = "en"
)

// StoredTemplate represents a dynamic notification template persisted in a store (PostgreSQL or memory).
type StoredTemplate struct {
	ID          string         `json:"id"`
	AppID       string         `json:"app_id"`
	Channel     domain.Channel `json:"channel"`
	Name        string         `json:"name"`
	Locale      string         `json:"locale"`
	Description string         `json:"description,omitempty"`
	Subject     string         `json:"subject,omitempty"`
	BodyHTML    string         `json:"body_html,omitempty"`
	BodyText    string         `json:"body_text,omitempty"`
	Version     int            `json:"version"`
	CreatedAt   time.Time      `json:"created_at"`
	UpdatedAt   time.Time      `json:"updated_at"`
}

// Normalize fills default AppID ("shared") and Locale ("en") and trims whitespace.
func (t *StoredTemplate) Normalize() {
	t.AppID = strings.TrimSpace(t.AppID)
	if t.AppID == "" {
		t.AppID = SharedAppID
	}
	t.Name = strings.TrimSpace(t.Name)
	t.Locale = strings.ToLower(strings.TrimSpace(t.Locale))
	if t.Locale == "" {
		t.Locale = DefaultLocale
	}
	t.Description = strings.TrimSpace(t.Description)
}

// Store persists dynamic notification templates.
type Store interface {
	Upsert(ctx context.Context, t StoredTemplate) (StoredTemplate, error)
	UpdateByID(ctx context.Context, t StoredTemplate) (StoredTemplate, error)
	GetByID(ctx context.Context, id string) (StoredTemplate, bool, error)
	GetByKey(ctx context.Context, appID string, ch domain.Channel, name, locale string) (StoredTemplate, bool, error)
	List(ctx context.Context, appID string, ch domain.Channel) ([]StoredTemplate, error)
	Delete(ctx context.Context, id string) (bool, error)
}

// NewTemplateID generates a unique template identifier.
func NewTemplateID() string {
	b := make([]byte, 10)
	_, _ = rand.Read(b)
	return fmt.Sprintf("tmpl_%s", hex.EncodeToString(b))
}

// MemoryStore is an in-memory implementation of Store for local dev and unit tests.
type MemoryStore struct {
	mu    sync.RWMutex
	byID  map[string]StoredTemplate
	byKey map[string]string // composite key -> ID
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		byID:  make(map[string]StoredTemplate),
		byKey: make(map[string]string),
	}
}

func (s *MemoryStore) Upsert(_ context.Context, t StoredTemplate) (StoredTemplate, error) {
	t.Normalize()
	now := time.Now().UTC()
	key := storeCompositeKey(t.AppID, t.Channel, t.Name, t.Locale)

	s.mu.Lock()
	defer s.mu.Unlock()

	if existingID, ok := s.byKey[key]; ok {
		existing := s.byID[existingID]
		existing.Description = t.Description
		existing.Subject = t.Subject
		existing.BodyHTML = t.BodyHTML
		existing.BodyText = t.BodyText
		existing.Version++
		existing.UpdatedAt = now
		s.byID[existingID] = existing
		return existing, nil
	}

	if t.ID == "" {
		t.ID = NewTemplateID()
	}
	t.Version = 1
	t.CreatedAt = now
	t.UpdatedAt = now
	s.byID[t.ID] = t
	s.byKey[key] = t.ID
	return t, nil
}

func (s *MemoryStore) UpdateByID(_ context.Context, t StoredTemplate) (StoredTemplate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.byID[t.ID]
	if !ok {
		return StoredTemplate{}, domain.ErrTemplateNotFound
	}

	oldKey := storeCompositeKey(existing.AppID, existing.Channel, existing.Name, existing.Locale)

	if t.AppID != "" {
		existing.AppID = strings.TrimSpace(t.AppID)
	}
	if t.Channel != "" {
		existing.Channel = t.Channel
	}
	if t.Name != "" {
		existing.Name = strings.TrimSpace(t.Name)
	}
	if t.Locale != "" {
		existing.Locale = strings.ToLower(strings.TrimSpace(t.Locale))
	}
	existing.Description = strings.TrimSpace(t.Description)
	existing.Subject = t.Subject
	existing.BodyHTML = t.BodyHTML
	existing.BodyText = t.BodyText
	existing.Version++
	existing.UpdatedAt = time.Now().UTC()

	newKey := storeCompositeKey(existing.AppID, existing.Channel, existing.Name, existing.Locale)
	if oldKey != newKey {
		delete(s.byKey, oldKey)
		s.byKey[newKey] = existing.ID
	}
	s.byID[existing.ID] = existing
	return existing, nil
}

func (s *MemoryStore) GetByID(_ context.Context, id string) (StoredTemplate, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.byID[id]
	return t, ok, nil
}

func (s *MemoryStore) GetByKey(_ context.Context, appID string, ch domain.Channel, name, locale string) (StoredTemplate, bool, error) {
	key := storeCompositeKey(appID, ch, name, locale)
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.byKey[key]
	if !ok {
		return StoredTemplate{}, false, nil
	}
	t, ok := s.byID[id]
	return t, ok, nil
}

func (s *MemoryStore) List(_ context.Context, appID string, ch domain.Channel) ([]StoredTemplate, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]StoredTemplate, 0, len(s.byID))
	for _, t := range s.byID {
		if appID != "" && t.AppID != appID {
			continue
		}
		if ch != "" && t.Channel != ch {
			continue
		}
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].AppID != out[j].AppID {
			return out[i].AppID < out[j].AppID
		}
		if out[i].Channel != out[j].Channel {
			return out[i].Channel < out[j].Channel
		}
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Locale < out[j].Locale
	})
	return out, nil
}

func (s *MemoryStore) Delete(_ context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.byID[id]
	if !ok {
		return false, nil
	}
	delete(s.byKey, storeCompositeKey(existing.AppID, existing.Channel, existing.Name, existing.Locale))
	delete(s.byID, id)
	return true, nil
}

func storeCompositeKey(appID string, ch domain.Channel, name, locale string) string {
	return strings.TrimSpace(appID) + "|" + string(ch) + "|" + strings.TrimSpace(name) + "|" + strings.ToLower(strings.TrimSpace(locale))
}
