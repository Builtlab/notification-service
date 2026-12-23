package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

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

// Allow checks and consumes 1 token for key immediately without blocking.
func (l *Limiter) Allow(key string) Decision {
	if l == nil || l.rps <= 0 {
		return Decision{Allowed: true}
	}

	now := l.nowFn()
	l.mu.Lock()
	defer l.mu.Unlock()

	l.trimIdleLocked(now)

	b := l.getOrCreateLocked(key, now)
	elapsed := now.Sub(b.lastFill).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(l.burst, b.tokens+elapsed*l.rps)
		b.lastFill = now
	}
	b.lastSeen = now

	limit := int(l.burst)
	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		remaining := int(math.Floor(b.tokens))
		resetSec := (l.burst - b.tokens) / l.rps
		return Decision{
			Allowed:   true,
			Limit:     limit,
			Remaining: remaining,
			ResetAt:   now.Add(time.Duration(math.Ceil(resetSec * float64(time.Second)))),
		}
	}

	deficit := 1.0 - b.tokens
	wait := time.Duration(math.Ceil((deficit / l.rps) * float64(time.Second)))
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

func (l *Limiter) getOrCreateLocked(key string, now time.Time) *bucket {
	if b, ok := l.buckets[key]; ok {
		return b
	}
	b := &bucket{
		tokens:   l.burst,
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
