package postgres

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/template"
)

func TestPostgresTemplateStore_Integration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping postgres template store integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pgStore, err := NewStore(ctx, dsn, 4, true)
	if err != nil {
		t.Fatalf("NewStore() error = %v", err)
	}
	defer pgStore.Close()

	ts := NewTemplateStore(pgStore.Pool())
	appID := "ci-app-" + time.Now().UTC().Format("150405.000000")

	// 1. Create
	created, err := ts.Upsert(ctx, template.StoredTemplate{
		AppID:    appID,
		Channel:  domain.ChannelEmail,
		Name:     "daily_digest",
		Locale:   "vi",
		Subject:  "Xin chào {{.Name}}",
		BodyHTML: "<h1>Xin chào {{.Name}}</h1>",
		BodyText: "Xin chào {{.Name}}",
	})
	if err != nil {
		t.Fatalf("Upsert(create) error = %v", err)
	}
	if created.Version != 1 {
		t.Fatalf("expected version 1, got %d", created.Version)
	}

	// 2. Upsert same key increments version
	upserted, err := ts.Upsert(ctx, template.StoredTemplate{
		AppID:    appID,
		Channel:  domain.ChannelEmail,
		Name:     "daily_digest",
		Locale:   "vi",
		Subject:  "Chào buổi sáng {{.Name}}",
		BodyHTML: "<h1>Chào buổi sáng {{.Name}}</h1>",
		BodyText: "Chào buổi sáng {{.Name}}",
	})
	if err != nil {
		t.Fatalf("Upsert(update) error = %v", err)
	}
	if upserted.ID != created.ID || upserted.Version != 2 {
		t.Fatalf("expected same ID and version 2, got id=%s version=%d", upserted.ID, upserted.Version)
	}

	// 3. GetByID & List
	got, ok, err := ts.GetByID(ctx, created.ID)
	if err != nil || !ok || got.Subject != "Chào buổi sáng {{.Name}}" {
		t.Fatalf("GetByID() got=%+v ok=%v err=%v", got, ok, err)
	}

	list, err := ts.List(ctx, appID, domain.ChannelEmail)
	if err != nil || len(list) != 1 {
		t.Fatalf("List() len=%d err=%v", len(list), err)
	}

	// 4. Delete
	deleted, err := ts.Delete(ctx, created.ID)
	if err != nil || !deleted {
		t.Fatalf("Delete() deleted=%v err=%v", deleted, err)
	}
}
