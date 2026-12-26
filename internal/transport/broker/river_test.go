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

func TestNotificationWorker_429NextDayDeferralForPromotions(t *testing.T) {
	fixedNow := time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	w := &notificationWorker{
		deferPolicy: RateLimitDeferPolicy{
			MaxConsecutive429: 3,
			Templates:         []string{"promotion", "campaign"},
			NextDayHourUTC:    1,
		},
		consecutive429: make(map[string]int),
		nowFn:          func() time.Time { return fixedNow },
	}

	promo := domain.Notification{ID: "ntf_promo_1", Template: "pazlo_promotion"}
	for i := 1; i <= 3; i++ {
		d, deferred, count := w.record429AndComputeSnooze(promo, 2*time.Second)
		if deferred || d != 2*time.Second || count != i {
			t.Fatalf("attempt %d: got (d=%v, deferred=%v, count=%d), want (2s, false, %d)", i, d, deferred, count, i)
		}
	}

	// 4th consecutive 429 (> 3) must defer to tomorrow 01:00 UTC (+0..5m jitter)
	d, deferred, count := w.record429AndComputeSnooze(promo, 2*time.Second)
	if !deferred || count != 4 {
		t.Fatalf("4th 429: got (deferred=%v, count=%d), want (true, 4)", deferred, count)
	}
	target := fixedNow.Add(d)
	if target.Day() != 27 || target.Hour() != 1 {
		t.Fatalf("expected tomorrow at 01:00 UTC, got %s", target.Format(time.RFC3339))
	}

	// Transactional template (otp) must NOT be deferred to next day
	otp := domain.Notification{ID: "ntf_otp_1", Template: "otp"}
	for i := 1; i <= 5; i++ {
		d, deferred, _ := w.record429AndComputeSnooze(otp, 2*time.Second)
		if deferred || d != 2*time.Second {
			t.Fatalf("otp attempt %d should stay short snooze, got (d=%v, deferred=%v)", i, d, deferred)
		}
	}
}
