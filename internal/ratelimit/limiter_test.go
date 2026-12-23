package ratelimit

import (
	"context"
	"testing"
	"time"
)

func TestLimiter_AllowAndRefill(t *testing.T) {
	now := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	l := New(2, 2) // 2 req/sec, burst 2
	l.nowFn = func() time.Time { return now }

	if d := l.Allow("app-a"); !d.Allowed || d.Remaining != 1 {
		t.Fatalf("1st allow = %+v", d)
	}
	if d := l.Allow("app-a"); !d.Allowed || d.Remaining != 0 {
		t.Fatalf("2nd allow = %+v", d)
	}
	if d := l.Allow("app-a"); d.Allowed || d.RetryAfter <= 0 {
		t.Fatalf("3rd allow should be rejected, got %+v", d)
	}

	// Separate caller key must not be affected.
	if d := l.Allow("app-b"); !d.Allowed {
		t.Fatalf("app-b should have its own bucket")
	}

	// Advance 500ms -> 1 token refilled.
	now = now.Add(500 * time.Millisecond)
	if d := l.Allow("app-a"); !d.Allowed {
		t.Fatalf("app-a should be allowed after refill")
	}
}

func TestLimiter_WaitRespectsContext(t *testing.T) {
	l := New(1, 1)
	if err := l.Wait(context.Background(), "provider"); err != nil {
		t.Fatalf("1st Wait() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := l.Wait(ctx, "provider"); err == nil {
		t.Fatalf("expected context deadline exceeded on 2nd Wait()")
	}
}
