package httpapi

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/QuDaMyker/notification-service/internal/apikey"
	"github.com/QuDaMyker/notification-service/internal/audit"
)

type ctxKey string

const (
	requestIDKey        ctxKey = "request_id"
	traceIDKey          ctxKey = "trace_id"
	actorKeyHashKey     ctxKey = "actor_key_hash"
	authAppIDKey        ctxKey = "auth_app_id"
	authServiceKeyKey   ctxKey = "auth_service_key"
	serviceRateLimitKey ctxKey = "service_rate_limit"
)

// AuthenticatedServiceKeyFromContext returns the verified DB-backed ServiceKey for the current request, if any.
func AuthenticatedServiceKeyFromContext(ctx context.Context) (*apikey.ServiceKey, bool) {
	if v, ok := ctx.Value(authServiceKeyKey).(*apikey.ServiceKey); ok && v != nil {
		return v, true
	}
	return nil, false
}

// ServiceRateLimit holds optional per-service RPS/burst overrides from a DB-backed ServiceKey.
type ServiceRateLimit struct {
	RPS   float64
	Burst int
}

// ServiceRateLimitFromContext returns custom rate limit overrides for the authenticated service, if any.
func ServiceRateLimitFromContext(ctx context.Context) (ServiceRateLimit, bool) {
	if v, ok := ctx.Value(serviceRateLimitKey).(ServiceRateLimit); ok {
		return v, true
	}
	return ServiceRateLimit{}, false
}

// AuthenticatedAppIDFromContext returns the app_id cryptographically bound to a DB-backed service API key.
// Empty when authenticated via a static/admin API key.
func AuthenticatedAppIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(authAppIDKey).(string); ok {
		return v
	}
	return ""
}

// RequestIDFromContext returns the request ID stored in ctx, if any.
func RequestIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(requestIDKey).(string); ok {
		return v
	}
	return ""
}

// TraceIDFromContext returns the distributed trace ID stored in ctx, if any.
func TraceIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(traceIDKey).(string); ok {
		return v
	}
	return ""
}

// ActorKeyHashFromContext returns the hashed API key fingerprint stored in ctx, if any.
func ActorKeyHashFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(actorKeyHashKey).(string); ok {
		return v
	}
	return ""
}

func clientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first, _, _ := strings.Cut(xff, ",")
		if ip := strings.TrimSpace(first); ip != "" {
			return ip
		}
	}
	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		return xri
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(r.RemoteAddr)
}

// extractTraceID resolves a trace ID from X-Trace-ID, W3C traceparent, or generates a 32-hex ID.
func extractTraceID(r *http.Request) string {
	if tid := strings.TrimSpace(r.Header.Get("X-Trace-ID")); tid != "" {
		return tid
	}
	// W3C Trace Context: "00-<32-hex-trace-id>-<16-hex-parent-id>-<2-hex-flags>"
	if tp := strings.TrimSpace(r.Header.Get("traceparent")); tp != "" {
		parts := strings.Split(tp, "-")
		if len(parts) >= 2 && len(parts[1]) == 32 {
			return parts[1]
		}
	}
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if reqID == "" {
			b := make([]byte, 8)
			_, _ = rand.Read(b)
			reqID = "req_" + hex.EncodeToString(b)
		}
		traceID := extractTraceID(r)

		w.Header().Set("X-Request-ID", reqID)
		w.Header().Set("X-Trace-ID", traceID)

		meta := &audit.RequestMeta{
			RequestID:  reqID,
			TraceID:    traceID,
			ActorAppID: strings.TrimSpace(r.Header.Get("X-App-ID")),
			ActorIP:    clientIP(r),
		}

		ctx := context.WithValue(r.Context(), requestIDKey, reqID)
		ctx = context.WithValue(ctx, traceIDKey, traceID)
		ctx = audit.WithRequestMeta(ctx, meta)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func loggingMiddleware(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)
			log.Info("http request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", rec.status,
				"duration_ms", time.Since(start).Milliseconds(),
				"request_id", RequestIDFromContext(r.Context()),
				"trace_id", TraceIDFromContext(r.Context()),
			)
		})
	}
}

func recoverMiddleware(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					log.Error("panic recovered",
						"panic", rec,
						"path", r.URL.Path,
						"request_id", RequestIDFromContext(r.Context()),
						"trace_id", TraceIDFromContext(r.Context()),
					)
					writeError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

func apiKeyAuthMiddleware(apiKeys, adminKeys []string, keyManager *apikey.Manager) func(http.Handler) http.Handler {
	if len(adminKeys) == 0 {
		adminKeys = apiKeys
	}
	return func(next http.Handler) http.Handler {
		if len(apiKeys) == 0 && len(adminKeys) == 0 && keyManager == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" || strings.HasPrefix(r.URL.Path, "/webhooks/") {
				next.ServeHTTP(w, r)
				return
			}

			provided := strings.TrimSpace(r.Header.Get("X-API-Key"))
			if provided == "" {
				auth := strings.TrimSpace(r.Header.Get("Authorization"))
				if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
					provided = strings.TrimSpace(auth[7:])
				}
			}

			isAdminRoute := strings.HasPrefix(r.URL.Path, "/api/v1/admin/")
			isAdminKey := matchesAnyKey(provided, adminKeys)
			isStaticKey := isAdminKey || matchesAnyKey(provided, apiKeys)

			var (
				boundAppID  string
				boundKey    *apikey.ServiceKey
				customLimit *ServiceRateLimit
			)
			if !isStaticKey && keyManager != nil {
				if svcKey, ok := keyManager.Verify(r.Context(), provided); ok {
					if isAdminRoute {
						writeError(w, r, http.StatusForbidden, "FORBIDDEN", "admin API key required")
						return
					}
					kCopy := svcKey
					boundKey = &kCopy
					boundAppID = svcKey.AppID
					if svcKey.RateLimitRPS != nil && *svcKey.RateLimitRPS > 0 {
						burst := 0
						if svcKey.RateLimitBurst != nil {
							burst = *svcKey.RateLimitBurst
						}
						customLimit = &ServiceRateLimit{
							RPS:   *svcKey.RateLimitRPS,
							Burst: burst,
						}
					}
				}
			}

			if isAdminRoute && !isAdminKey {
				writeError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "missing or invalid admin API key")
				return
			}
			if !isStaticKey && boundAppID == "" {
				writeError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "missing or invalid API key")
				return
			}

			keyHash := audit.HashAPIKey(provided)
			if meta := audit.RequestMetaFromContext(r.Context()); meta != nil {
				meta.SetActorKeyHash(keyHash)
				if boundAppID != "" {
					meta.SetActorAppID(boundAppID)
				}
			}
			ctx := context.WithValue(r.Context(), actorKeyHashKey, keyHash)
			if boundAppID != "" {
				ctx = context.WithValue(ctx, authAppIDKey, boundAppID)
			}
			if boundKey != nil {
				ctx = context.WithValue(ctx, authServiceKeyKey, boundKey)
			}
			if customLimit != nil {
				ctx = context.WithValue(ctx, serviceRateLimitKey, *customLimit)
			}
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func matchesAnyKey(provided string, allowed []string) bool {
	if provided == "" {
		return false
	}
	pBytes := []byte(provided)
	for _, k := range allowed {
		if subtle.ConstantTimeCompare(pBytes, []byte(k)) == 1 {
			return true
		}
	}
	return false
}
