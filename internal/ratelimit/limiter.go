package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

// QuotaLimiter is the common interface implemented by both in-memory Limiter and RedisLimiter.
type QuotaLimiter interface {
	AllowCtx(ctx context.Context, key string) Decision
	AllowWithQuotaCtx(ctx context.Context, key string, rps float64, burst int) Decision
	Wait(ctx context.Context, key string) error
}

// Decision reports the outcome of a rate limit check for a key.
type Decision struct {
	Allowed    bool
	Limit      int
	Remaining  int
	ResetAt    time.Time
	RetryAfter time.Duration
}

type bucket struct {
	tokens   float64
	lastFill time.Time
	lastSeen time.Time
}

// Limiter is a concurrency-safe per-key token bucket rate limiter with idle bucket eviction.
type Limiter struct {
	rps      float64
	burst    float64
	idleTTL  time.Duration
	nowFn    func() time.Time
	mu       sync.Mutex
	buckets  map[string]*bucket
	lastTrim time.Time
}

// New creates a per-key token bucket limiter.
// rps <= 0 disables rate limiting (all requests allowed).
func New(rps float64, burst int) *Limiter {
	if burst < 1 && rps > 0 {
		burst = int(math.Ceil(rps))
		if burst < 1 {
			burst = 1
		}
	}
	return &Limiter{
		rps:      rps,
		burst:    float64(burst),
		idleTTL:  10 * time.Minute,
		nowFn:    time.Now,
		buckets:  make(map[string]*bucket),
		lastTrim: time.Now(),
	}
}

// AllowCtx implements QuotaLimiter using the limiter's default quota.
func (l *Limiter) AllowCtx(_ context.Context, key string) Decision {
	return l.Allow(key)
}

// AllowWithQuotaCtx implements QuotaLimiter with a custom per-service quota.
func (l *Limiter) AllowWithQuotaCtx(_ context.Context, key string, rps float64, burst int) Decision {
	return l.AllowWithQuota(key, rps, burst)
}

// Allow checks and consumes 1 token for key immediately using the limiter's default quota.
func (l *Limiter) Allow(key string) Decision {
	if l == nil {
		return Decision{Allowed: true}
	}
	return l.AllowWithQuota(key, l.rps, int(l.burst))
}

// AllowWithQuota checks and consumes 1 token for key using a custom per-service rps/burst quota.
// If rps <= 0, it falls back to the limiter's default rps/burst.
func (l *Limiter) AllowWithQuota(key string, rps float64, burst int) Decision {
	if l == nil {
		return Decision{Allowed: true}
	}
	effRPS := rps
	effBurst := float64(burst)
	if effRPS <= 0 {
		effRPS = l.rps
		effBurst = l.burst
	}
	if effRPS <= 0 {
		return Decision{Allowed: true}
	}
	if effBurst < 1 {
		effBurst = math.Max(1, math.Ceil(effRPS))
	}

	now := l.nowFn()
	l.mu.Lock()
	defer l.mu.Unlock()

	l.trimIdleLocked(now)

	b := l.getOrCreateLocked(key, now, effBurst)
	elapsed := now.Sub(b.lastFill).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(effBurst, b.tokens+elapsed*effRPS)
		b.lastFill = now
	}
	if b.tokens > effBurst {
		b.tokens = effBurst
	}
	b.lastSeen = now

	limit := int(effBurst)
	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		remaining := int(math.Floor(b.tokens))
		resetSec := (effBurst - b.tokens) / effRPS
		return Decision{
			Allowed:   true,
			Limit:     limit,
			Remaining: remaining,
			ResetAt:   now.Add(time.Duration(math.Ceil(resetSec * float64(time.Second)))),
		}
	}

	deficit := 1.0 - b.tokens
	wait := time.Duration(math.Ceil((deficit / effRPS) * float64(time.Second)))
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	return Decision{
		Allowed:    false,
		Limit:      limit,
		Remaining:  0,
		ResetAt:    now.Add(wait),
		RetryAfter: wait,
	}
}

// Wait blocks until a token is available for key or ctx is canceled.
// Used by outbound provider senders to smoothly pace external API calls.
func (l *Limiter) Wait(ctx context.Context, key string) error {
	if l == nil || l.rps <= 0 {
		return nil
	}

	for {
		dec := l.Allow(key)
		if dec.Allowed {
			return nil
		}
		timer := time.NewTimer(dec.RetryAfter)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (l *Limiter) getOrCreateLocked(key string, now time.Time, initialBurst float64) *bucket {
	if b, ok := l.buckets[key]; ok {
		return b
	}
	b := &bucket{
		tokens:   initialBurst,
		lastFill: now,
		lastSeen: now,
	}
	l.buckets[key] = b
	return b
}

func (l *Limiter) trimIdleLocked(now time.Time) {
	if now.Sub(l.lastTrim) < l.idleTTL {
		return
	}
	for k, b := range l.buckets {
		if now.Sub(b.lastSeen) >= l.idleTTL {
			delete(l.buckets, k)
		}
	}
	l.lastTrim = now
}
