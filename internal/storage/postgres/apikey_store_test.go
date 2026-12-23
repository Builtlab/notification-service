package postgres

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/apikey"
)

func TestPostgresAPIKeyStore_Integration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping postgres api key integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pgStore, err := NewStore(ctx, dsn, 4, true)
	if err != nil {
		t.Fatalf("NewStore() error = %v", err)
	}
	defer pgStore.Close()

	mgr := apikey.NewManager(NewAPIKeyStore(pgStore.Pool()))
	appID := "ci-svc-" + time.Now().UTC().Format("150405.000000")

	created, err := mgr.Create(ctx, apikey.CreateInput{
		AppID: appID,
		Name:  "CI Primary Key",
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	verified, ok := mgr.Verify(ctx, created.PlaintextKey)
	if !ok || verified.AppID != appID {
		t.Fatalf("Verify() ok=%v app=%q", ok, verified.AppID)
	}

	rotated, err := mgr.Rotate(ctx, created.Key.ID)
	if err != nil {
		t.Fatalf("Rotate() error = %v", err)
	}

	if _, ok := mgr.Verify(ctx, created.PlaintextKey); ok {
		t.Fatalf("old key must be rejected after rotation")
	}
	if _, ok := mgr.Verify(ctx, rotated.PlaintextKey); !ok {
		t.Fatalf("new rotated key must verify")
	}
}
