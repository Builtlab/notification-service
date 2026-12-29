package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/QuDaMyker/notification-service/internal/ratelimit"
)

// WithRateLimiter attaches an inbound per-caller HTTP rate limiter (in-memory or Redis) to the server.
func WithRateLimiter(l ratelimit.QuotaLimiter) ServerOption {
	return func(o *serverOptions) {
		o.rateLimiter = l
	}
}

func rateLimitMiddleware(limiter ratelimit.QuotaLimiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if limiter == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" || strings.HasPrefix(r.URL.Path, "/webhooks/") {
				next.ServeHTTP(w, r)
				return
			}

			key := callerRateLimitKey(r)
			var dec ratelimit.Decision
			if override, ok := ServiceRateLimitFromContext(r.Context()); ok {
				dec = limiter.AllowWithQuotaCtx(r.Context(), key, override.RPS, override.Burst)
			} else {
				dec = limiter.AllowCtx(r.Context(), key)
			}

			if dec.Limit > 0 {
				w.Header().Set("X-RateLimit-Limit", strconv.Itoa(dec.Limit))
				w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(dec.Remaining))
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(dec.ResetAt.Unix(), 10))
			}

			if !dec.Allowed {
				retrySec := int(math.Ceil(dec.RetryAfter.Seconds()))
				if retrySec < 1 {
					retrySec = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(retrySec))
				writeError(w, r, http.StatusTooManyRequests, "RATE_LIMITED", "rate limit exceeded, please retry later")
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

// callerRateLimitKey isolates rate limit buckets per calling service (X-App-ID -> API Key hash -> IP)
// so a burst from one service cannot starve another service.
func callerRateLimitKey(r *http.Request) string {
	if boundApp := AuthenticatedAppIDFromContext(r.Context()); boundApp != "" {
		return "app:" + boundApp
	}
	if appID := strings.TrimSpace(r.Header.Get("X-App-ID")); appID != "" {
		return "app:" + appID
	}
	if key := strings.TrimSpace(r.Header.Get("X-API-Key")); key != "" {
		sum := sha256.Sum256([]byte(key))
		return "key:" + hex.EncodeToString(sum[:6])
	}
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		sum := sha256.Sum256([]byte(strings.TrimSpace(auth[7:])))
		return "key:" + hex.EncodeToString(sum[:6])
	}
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first, _, _ := strings.Cut(xff, ",")
		if ip := strings.TrimSpace(first); ip != "" {
			return "ip:" + ip
		}
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return "ip:" + host
	}
	return "ip:" + strings.TrimSpace(r.RemoteAddr)
}
