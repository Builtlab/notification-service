package broker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func TestRiverBroker_Integration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping river integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New() error = %v", err)
	}
	defer pool.Close()

	rb, err := NewRiverBroker(ctx, RiverConfig{
		Pool:        pool,
		Concurrency: 2,
		MaxAttempts: 2,
		AutoMigrate: true,
	}, nil)
	if err != nil {
		t.Fatalf("NewRiverBroker() error = %v", err)
	}
	defer func() { _ = rb.Close() }()

	received := make(chan domain.Notification, 1)
	rb.SetAttemptHandler(func(_ context.Context, n domain.Notification, attempt, _ int) error {
		if attempt != 1 {
			t.Errorf("expected attempt 1, got %d", attempt)
		}
		received <- n
		return nil
	})

	if err := rb.Start(ctx, nil); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	want := domain.Notification{
		ID:        "ntf_river_ci_" + time.Now().UTC().Format("150405.000000"),
		Channel:   domain.ChannelEmail,
		Recipient: domain.Recipient{Email: "river-ci@example.com"},
		Subject:   "River CI",
		BodyText:  "Hello from River",
	}
	if err := rb.Publish(ctx, want); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	select {
	case got := <-received:
		if got.ID != want.ID || got.Recipient.Email != want.Recipient.Email {
			t.Fatalf("received %+v, want %+v", got, want)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for River worker delivery")
	}
}
