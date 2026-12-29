package httpapi

import (
	"errors"
	"net/http"
	"strings"

	"github.com/QuDaMyker/notification-service/internal/apikey"
	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/configstore"
	"github.com/QuDaMyker/notification-service/internal/ratelimit"
)

// ServerOption customizes optional Server capabilities.
type ServerOption func(*serverOptions)

type serverOptions struct {
	keyManager          *apikey.Manager
	adminKeys           []string
	rateLimiter         ratelimit.QuotaLimiter
	configStore         configstore.Store
	configReload        ConfigReloadFunc
	resendWebhookSecret string
	cooldownStore       channel.CooldownStore
}

// WithAPIKeyManager enables per-service API key management and verification.
func WithAPIKeyManager(mgr *apikey.Manager, adminKeys []string) ServerOption {
	return func(o *serverOptions) {
		o.keyManager = mgr
		o.adminKeys = adminKeys
	}
}

func (s *Server) handleCreateAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keyManager == nil {
		writeError(w, r, http.StatusNotImplemented, "API_KEY_MANAGER_DISABLED", "service api key manager is not configured")
		return
	}
	var in apikey.CreateInput
	if err := decodeJSON(r, &in); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	res, err := s.keyManager.Create(r.Context(), in)
	if err != nil {
		status := http.StatusInternalServerError
		code := "CREATE_API_KEY_FAILED"
		if errors.Is(err, apikey.ErrInvalidKey) {
			status = http.StatusBadRequest
			code = "INVALID_INPUT"
		}
		writeError(w, r, status, code, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (s *Server) handleListAPIKeys(w http.ResponseWriter, r *http.Request) {
	if s.keyManager == nil {
		writeError(w, r, http.StatusNotImplemented, "API_KEY_MANAGER_DISABLED", "service api key manager is not configured")
		return
	}
	appID := strings.TrimSpace(r.URL.Query().Get("app_id"))
	keys, err := s.keyManager.List(r.Context(), appID)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "LIST_API_KEYS_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":    len(keys),
		"api_keys": keys,
	})
}

func (s *Server) handleGetAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keyManager == nil {
		writeError(w, r, http.StatusNotImplemented, "API_KEY_MANAGER_DISABLED", "service api key manager is not configured")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	k, err := s.keyManager.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, apikey.ErrKeyNotFound) {
			writeError(w, r, http.StatusNotFound, "API_KEY_NOT_FOUND", err.Error())
			return
		}
		writeError(w, r, http.StatusInternalServerError, "GET_API_KEY_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, k)
}

func (s *Server) handleUpdateAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keyManager == nil {
		writeError(w, r, http.StatusNotImplemented, "API_KEY_MANAGER_DISABLED", "service api key manager is not configured")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	var in apikey.UpdateInput
	if err := decodeJSON(r, &in); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	updated, err := s.keyManager.Update(r.Context(), id, in)
	if err != nil {
		if errors.Is(err, apikey.ErrKeyNotFound) {
			writeError(w, r, http.StatusNotFound, "API_KEY_NOT_FOUND", err.Error())
			return
		}
		writeError(w, r, http.StatusInternalServerError, "UPDATE_API_KEY_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleRotateAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keyManager == nil {
		writeError(w, r, http.StatusNotImplemented, "API_KEY_MANAGER_DISABLED", "service api key manager is not configured")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	res, err := s.keyManager.Rotate(r.Context(), id)
	if err != nil {
		if errors.Is(err, apikey.ErrKeyNotFound) {
			writeError(w, r, http.StatusNotFound, "API_KEY_NOT_FOUND", err.Error())
			return
		}
		writeError(w, r, http.StatusInternalServerError, "ROTATE_API_KEY_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (s *Server) handleRevokeAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keyManager == nil {
		writeError(w, r, http.StatusNotImplemented, "API_KEY_MANAGER_DISABLED", "service api key manager is not configured")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if _, err := s.keyManager.Revoke(r.Context(), id); err != nil {
		if errors.Is(err, apikey.ErrKeyNotFound) {
			writeError(w, r, http.StatusNotFound, "API_KEY_NOT_FOUND", err.Error())
			return
		}
		writeError(w, r, http.StatusInternalServerError, "REVOKE_API_KEY_FAILED", err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
