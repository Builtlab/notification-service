package ratelimit

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisLimiter_Integration(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set; skipping redis rate limiter integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = client.Close() }()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	key := "ci-test-" + time.Now().UTC().Format("150405.000000")
	lim := NewRedisLimiter(client, "ntf:rl:test:", 50, 100, nil)

	// Per-service tight quota: 1 rps / 2 burst.
	if d := lim.AllowWithQuotaCtx(ctx, key, 1, 2); !d.Allowed || d.Remaining != 1 || d.Limit != 2 {
		t.Fatalf("1st allow = %+v", d)
	}
	if d := lim.AllowWithQuotaCtx(ctx, key, 1, 2); !d.Allowed || d.Remaining != 0 {
		t.Fatalf("2nd allow = %+v", d)
	}
	if d := lim.AllowWithQuotaCtx(ctx, key, 1, 2); d.Allowed || d.RetryAfter <= 0 {
		t.Fatalf("3rd allow should be rejected, got %+v", d)
	}
}
