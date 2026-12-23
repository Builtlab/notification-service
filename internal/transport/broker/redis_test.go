package broker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func TestRedisBroker_Integration(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set; skipping redis integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	suffix := time.Now().UTC().Format("150405.000000")
	rb, err := NewRedisBroker(ctx, RedisConfig{
		Addr:         addr,
		Stream:       "notifications:test:" + suffix,
		DLQStream:    "notifications:test:dlq:" + suffix,
		Group:        "test-workers-" + suffix,
		Concurrency:  1,
		BlockTimeout: 200 * time.Millisecond,
	}, nil)
	if err != nil {
		t.Fatalf("NewRedisBroker() error = %v", err)
	}
	defer func() { _ = rb.Close() }()

	received := make(chan domain.Notification, 1)
	if err := rb.Start(ctx, func(_ context.Context, n domain.Notification) error {
		received <- n
		return nil
	}); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	want := domain.Notification{
		ID:        "ntf_redis_ci_1",
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "redis-ci@example.com"},
		Subject:   "Redis CI",
		BodyText:  "Hello from Redis Streams",
	}
	if err := rb.Publish(ctx, want); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	select {
	case got := <-received:
		if got.ID != want.ID || got.Recipient.Email != want.Recipient.Email {
			t.Fatalf("received %+v, want %+v", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Redis Streams consumer delivery")
	}
}
