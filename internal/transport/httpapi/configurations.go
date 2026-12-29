package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/configstore"
)

// ConfigReloadFunc rebuilds runtime components (e.g. email provider fallback chain) after config changes.
type ConfigReloadFunc func(ctx context.Context) ([]string, error)

// WithConfigStore enables dynamic configuration_category and configuration_data admin APIs.
func WithConfigStore(store configstore.Store, reloadFn ConfigReloadFunc) ServerOption {
	return func(o *serverOptions) {
		o.configStore = store
		o.configReload = reloadFn
	}
}

func (s *Server) handleListConfigCategories(w http.ResponseWriter, r *http.Request) {
	if s.configStore == nil {
		writeError(w, r, http.StatusNotImplemented, "CONFIG_STORE_DISABLED", "configuration store is not configured")
		return
	}
	cats, err := s.configStore.ListCategories(r.Context())
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "LIST_CATEGORIES_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":      len(cats),
		"categories": cats,
	})
}

func (s *Server) handleUpsertConfigCategory(w http.ResponseWriter, r *http.Request) {
	if s.configStore == nil {
		writeError(w, r, http.StatusNotImplemented, "CONFIG_STORE_DISABLED", "configuration store is not configured")
		return
	}
	var cat configstore.Category
	if err := decodeJSON(r, &cat); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	saved, err := s.configStore.UpsertCategory(r.Context(), cat)
	if err != nil {
		status := http.StatusInternalServerError
		code := "UPSERT_CATEGORY_FAILED"
		if errors.Is(err, configstore.ErrInvalidInput) {
			status = http.StatusBadRequest
			code = "INVALID_INPUT"
		}
		writeError(w, r, status, code, err.Error())
		return
	}
	s.recordAudit(r, "", "config.category_upsert", "configuration_category", saved.ID, audit.OutcomeSuccess, http.StatusOK, "", map[string]any{
		"code": saved.Code,
		"name": saved.Name,
	})
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleListConfigurations(w http.ResponseWriter, r *http.Request) {
	if s.configStore == nil {
		writeError(w, r, http.StatusNotImplemented, "CONFIG_STORE_DISABLED", "configuration store is not configured")
		return
	}
	category := strings.TrimSpace(r.URL.Query().Get("category"))
	items, err := s.configStore.ListItems(r.Context(), category)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "LIST_CONFIGURATIONS_FAILED", err.Error())
		return
	}
	masked := make([]configstore.Item, len(items))
	for i, it := range items {
		masked[i] = configstore.MaskItem(it)
	}

	var activeProviders []string
	if s.configReload != nil {
		if active, err := s.configReload(r.Context()); err == nil {
			activeProviders = active
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"count":                  len(masked),
		"configurations":         masked,
		"active_email_providers": activeProviders,
		"provider_cooldowns":     s.listProviderCooldowns(r.Context()),
	})
}

func (s *Server) handleUpsertConfiguration(w http.ResponseWriter, r *http.Request) {
	if s.configStore == nil {
		writeError(w, r, http.StatusNotImplemented, "CONFIG_STORE_DISABLED", "configuration store is not configured")
		return
	}
	var in configstore.UpsertItemInput
	if err := decodeJSON(r, &in); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	saved, err := s.configStore.UpsertItem(r.Context(), in)
	if err != nil {
		status, code := mapConfigError(err)
		writeError(w, r, status, code, err.Error())
		return
	}

	var activeProviders []string
	if s.configReload != nil && (saved.CategoryCode == configstore.CategoryEmailProviders || saved.CategoryCode == configstore.CategoryDelivery) {
		if active, reloadErr := s.configReload(r.Context()); reloadErr == nil {
			activeProviders = active
		} else {
			s.log.Warn("failed to reload runtime configs after config upsert", "error", reloadErr)
		}
	}

	s.recordAudit(r, "", "config.upsert", "configuration_data", saved.ID, audit.OutcomeSuccess, http.StatusOK, "", map[string]any{
		"category":   saved.CategoryCode,
		"key":        saved.Key,
		"is_enabled": saved.IsEnabled,
		"priority":   saved.Priority,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"configuration":          configstore.MaskItem(saved),
		"active_email_providers": activeProviders,
	})
}

func (s *Server) handleUpdateConfiguration(w http.ResponseWriter, r *http.Request) {
	if s.configStore == nil {
		writeError(w, r, http.StatusNotImplemented, "CONFIG_STORE_DISABLED", "configuration store is not configured")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	var in configstore.UpdateItemInput
	if err := decodeJSON(r, &in); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	saved, err := s.configStore.UpdateItem(r.Context(), id, in)
	if err != nil {
		status, code := mapConfigError(err)
		writeError(w, r, status, code, err.Error())
		return
	}

	var activeProviders []string
	if s.configReload != nil && (saved.CategoryCode == configstore.CategoryEmailProviders || saved.CategoryCode == configstore.CategoryDelivery) {
		if active, reloadErr := s.configReload(r.Context()); reloadErr == nil {
			activeProviders = active
		} else {
			s.log.Warn("failed to reload runtime configs after config update", "error", reloadErr)
		}
	}

	s.recordAudit(r, "", "config.update", "configuration_data", saved.ID, audit.OutcomeSuccess, http.StatusOK, "", map[string]any{
		"category":   saved.CategoryCode,
		"key":        saved.Key,
		"is_enabled": saved.IsEnabled,
		"priority":   saved.Priority,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"configuration":          configstore.MaskItem(saved),
		"active_email_providers": activeProviders,
	})
}

func (s *Server) handleDeleteConfiguration(w http.ResponseWriter, r *http.Request) {
	if s.configStore == nil {
		writeError(w, r, http.StatusNotImplemented, "CONFIG_STORE_DISABLED", "configuration store is not configured")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	deleted, err := s.configStore.DeleteItem(r.Context(), id)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "DELETE_CONFIGURATION_FAILED", err.Error())
		return
	}
	if !deleted {
		writeError(w, r, http.StatusNotFound, "CONFIGURATION_NOT_FOUND", "configuration item not found")
		return
	}
	if s.configReload != nil {
		_, _ = s.configReload(r.Context())
	}
	s.recordAudit(r, "", "config.delete", "configuration_data", id, audit.OutcomeSuccess, http.StatusNoContent, "", nil)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleReloadConfigurations(w http.ResponseWriter, r *http.Request) {
	if s.configReload == nil {
		writeJSON(w, http.StatusOK, map[string]any{"active_email_providers": []string{}})
		return
	}
	active, err := s.configReload(r.Context())
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "RELOAD_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                 "reloaded",
		"active_email_providers": active,
	})
}

func mapConfigError(err error) (int, string) {
	switch {
	case errors.Is(err, configstore.ErrInvalidInput):
		return http.StatusBadRequest, "INVALID_INPUT"
	case errors.Is(err, configstore.ErrCategoryNotFound):
		return http.StatusNotFound, "CATEGORY_NOT_FOUND"
	case errors.Is(err, configstore.ErrItemNotFound):
		return http.StatusNotFound, "CONFIGURATION_NOT_FOUND"
	default:
		return http.StatusInternalServerError, "CONFIGURATION_ERROR"
	}
}
