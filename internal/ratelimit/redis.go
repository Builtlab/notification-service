package ratelimit

import (
	"context"
	"log/slog"
	"math"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucketLua atomically refills and consumes 1 token in Redis using a Hash.
// KEYS[1] = bucket key
// ARGV[1] = rps (float)
// ARGV[2] = burst (float)
// ARGV[3] = now_ms (int64)
// ARGV[4] = ttl_ms (int64)
// Returns: {allowed (0|1), remaining (int), retry_after_ms (int), reset_ms (int)}
var tokenBucketLua = redis.NewScript(`
local key = KEYS[1]
local rps = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local ttl_ms = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "ts_ms")
local tokens = tonumber(data[1])
local ts_ms = tonumber(data[2])

if tokens == nil or ts_ms == nil then
	tokens = burst
	ts_ms = now_ms
else
	local elapsed_sec = math.max(0, (now_ms - ts_ms) / 1000.0)
	tokens = math.min(burst, tokens + elapsed_sec * rps)
	ts_ms = now_ms
end

if tokens > burst then
	tokens = burst
end

local allowed = 0
local retry_ms = 0
if tokens >= 1.0 then
	tokens = tokens - 1.0
	allowed = 1
else
	local deficit = 1.0 - tokens
	retry_ms = math.ceil((deficit / rps) * 1000.0)
	if retry_ms < 1 then retry_ms = 1 end
end

local reset_ms = math.ceil(((burst - tokens) / rps) * 1000.0)
redis.call("HSET", key, "tokens", tostring(tokens), "ts_ms", tostring(ts_ms))
redis.call("PEXPIRE", key, ttl_ms)

return {allowed, math.floor(tokens), retry_ms, reset_ms}
`)

// RedisLimiter is a distributed atomic token-bucket limiter backed by Redis Lua scripts.
// If Redis is temporarily unavailable, it fails over to an embedded local Limiter.
type RedisLimiter struct {
	client   *redis.Client
	prefix   string
	rps      float64
	burst    int
	ttl      time.Duration
	fallback *Limiter
	log      *slog.Logger
}

// NewRedisLimiter creates a Redis-backed distributed QuotaLimiter.
func NewRedisLimiter(client *redis.Client, prefix string, rps float64, burst int, log *slog.Logger) *RedisLimiter {
	if prefix == "" {
		prefix = "ntf:rl:"
	}
	if burst < 1 && rps > 0 {
		burst = int(math.Ceil(rps))
		if burst < 1 {
			burst = 1
		}
	}
	if log == nil {
		log = slog.Default()
	}
	return &RedisLimiter{
		client:   client,
		prefix:   prefix,
		rps:      rps,
		burst:    burst,
		ttl:      10 * time.Minute,
		fallback: New(rps, burst),
		log:      log,
	}
}

func (r *RedisLimiter) AllowCtx(ctx context.Context, key string) Decision {
	return r.AllowWithQuotaCtx(ctx, key, r.rps, r.burst)
}

func (r *RedisLimiter) AllowWithQuotaCtx(ctx context.Context, key string, rps float64, burst int) Decision {
	effRPS := rps
	effBurst := burst
	if effRPS <= 0 {
		effRPS = r.rps
		effBurst = r.burst
	}
	if effRPS <= 0 {
		return Decision{Allowed: true}
	}
	if effBurst < 1 {
		effBurst = int(math.Max(1, math.Ceil(effRPS)))
	}

	now := time.Now().UTC()
	res, err := tokenBucketLua.Run(ctx, r.client, []string{r.prefix + key},
		strconv.FormatFloat(effRPS, 'f', -1, 64),
		strconv.Itoa(effBurst),
		strconv.FormatInt(now.UnixMilli(), 10),
		strconv.FormatInt(r.ttl.Milliseconds(), 10),
	).Int64Slice()
	if err != nil || len(res) < 4 {
		r.log.Warn("redis rate limit failed, falling back to local limiter", "key", key, "error", err)
		return r.fallback.AllowWithQuota(key, effRPS, effBurst)
	}

	allowed := res[0] == 1
	remaining := int(res[1])
	retryAfter := time.Duration(res[2]) * time.Millisecond
	resetDur := time.Duration(res[3]) * time.Millisecond
	if !allowed && resetDur < retryAfter {
		resetDur = retryAfter
	}

	return Decision{
		Allowed:    allowed,
		Limit:      effBurst,
		Remaining:  remaining,
		ResetAt:    now.Add(resetDur),
		RetryAfter: retryAfter,
	}
}

func (r *RedisLimiter) Wait(ctx context.Context, key string) error {
	if r.rps <= 0 {
		return nil
	}
	for {
		dec := r.AllowCtx(ctx, key)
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
