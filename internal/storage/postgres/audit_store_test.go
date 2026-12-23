package postgres

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/audit"
)

func TestPostgresAuditStore_Integration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping postgres audit store integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pgStore, err := NewStore(ctx, dsn, 4, true)
	if err != nil {
		t.Fatalf("NewStore() error = %v", err)
	}
	defer pgStore.Close()

	as := NewAuditStore(pgStore.Pool())
	appID := "audit-ci-" + time.Now().UTC().Format("150405.000000")

	entry := audit.Entry{
		ID:           "aud_ci_" + time.Now().UTC().Format("150405.000000"),
		RequestID:    "req_ci_1",
		TraceID:      "4bf92f3577b34da6a3ce929d0e0e4736",
		ActorAppID:   appID,
		ActorKeyHash: audit.HashAPIKey("test-key"),
		ActorIP:      "127.0.0.1",
		Action:       audit.ActionTemplateUpsert,
		ResourceType: audit.ResourceTemplate,
		ResourceID:   "tmpl_ci_1",
		Outcome:      audit.OutcomeSuccess,
		StatusCode:   201,
		Details:      map[string]any{"name": "welcome", "version": 1},
		CreatedAt:    time.Now().UTC(),
	}

	if err := as.Record(ctx, entry); err != nil {
		t.Fatalf("Record() error = %v", err)
	}

	got, err := as.List(ctx, audit.Filter{
		TraceID:    entry.TraceID,
		ActorAppID: appID,
		Action:     audit.ActionTemplateUpsert,
		Limit:      10,
	})
	if err != nil || len(got) != 1 {
		t.Fatalf("List() len=%d err=%v", len(got), err)
	}
	if got[0].ID != entry.ID || got[0].TraceID != entry.TraceID || got[0].ActorKeyHash != entry.ActorKeyHash {
		t.Fatalf("unexpected audit entry: %+v", got[0])
	}
}
