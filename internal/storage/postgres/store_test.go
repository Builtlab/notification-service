package postgres

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/service"
)

func TestPostgresStore_Integration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping postgres integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store, err := NewStore(ctx, dsn, 4, true)
	if err != nil {
		t.Fatalf("NewStore() error = %v", err)
	}
	defer store.Close()

	if err := store.Ping(ctx); err != nil {
		t.Fatalf("Ping() error = %v", err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	id := "ntf_ci_" + now.Format("20060102150405.000000")
	idemp := "idem_" + id

	rec := service.NotificationRecord{
		Result: domain.SendResult{
			NotificationID:    id,
			Channel:           domain.ChannelEmail,
			Provider:          "cloudflare_api",
			ProviderMessageID: "cf-ci-1",
			Status:            domain.StatusSent,
			Attempts:          1,
			CreatedAt:         now,
			UpdatedAt:         now,
		},
		IdempotencyKey: idemp,
		AppID:          "ci-test",
		Recipient:      domain.Recipient{Email: "ci@example.com"},
		Template:       "welcome",
		Subject:        "Welcome CI",
		Metadata:       map[string]string{"env": "ci"},
	}

	if err := store.Save(ctx, rec); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	if err := store.RecordAttempt(ctx, service.DeliveryAttempt{
		NotificationID: id,
		AttemptNumber:  1,
		Provider:       "cloudflare_api",
		Status:         domain.StatusSent,
		StatusCode:     200,
		DurationMs:     42,
		CreatedAt:      now,
	}); err != nil {
		t.Fatalf("RecordAttempt() error = %v", err)
	}

	got, ok, err := store.GetByID(ctx, id)
	if err != nil || !ok {
		t.Fatalf("GetByID() ok=%v err=%v", ok, err)
	}
	if got.Status != domain.StatusSent || got.ProviderMessageID != "cf-ci-1" {
		t.Fatalf("unexpected GetByID result: %+v", got)
	}

	gotIdemp, ok, err := store.GetByIdempotencyKey(ctx, idemp)
	if err != nil || !ok || gotIdemp.NotificationID != id {
		t.Fatalf("GetByIdempotencyKey() got=%+v ok=%v err=%v", gotIdemp, ok, err)
	}

	list, err := store.List(ctx, service.ListFilter{AppID: "ci-test", Channel: domain.ChannelEmail, Limit: 10})
	if err != nil || len(list) == 0 {
		t.Fatalf("List() len=%d err=%v", len(list), err)
	}
}
