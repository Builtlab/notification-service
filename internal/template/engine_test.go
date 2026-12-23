package template

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func TestEngine_EmbeddedTemplates(t *testing.T) {
	engine, err := NewEngine("")
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}

	list := engine.List()
	if len(list) < 3 {
		t.Fatalf("expected at least 3 embedded templates, got %d", len(list))
	}

	res, err := engine.Render(domain.ChannelEmail, "welcome", map[string]any{
		"AppName":   "NutriFit",
		"Name":      "Danh <script>alert(1)</script>",
		"ActionURL": "https://nutrifit.app/start",
	})
	if err != nil {
		t.Fatalf("Render(welcome) error = %v", err)
	}

	if !strings.Contains(res.Subject, "NutriFit") {
		t.Errorf("subject missing AppName: %q", res.Subject)
	}
	// HTML template must escape script tags.
	if strings.Contains(res.BodyHTML, "<script>") {
		t.Errorf("HTML output was not escaped: %q", res.BodyHTML)
	}
	if !strings.Contains(res.BodyHTML, "https://nutrifit.app/start") {
		t.Errorf("HTML output missing ActionURL")
	}
	if !strings.Contains(res.BodyText, "https://nutrifit.app/start") {
		t.Errorf("Text output missing ActionURL")
	}
}

func TestEngine_OptionalFieldOmitted(t *testing.T) {
	engine, err := NewEngine("")
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}

	res, err := engine.Render(domain.ChannelEmail, "welcome", map[string]any{
		"AppName": "Pazlo",
		"Name":    "Alice",
	})
	if err != nil {
		t.Fatalf("Render(welcome) error = %v", err)
	}
	if strings.Contains(res.BodyHTML, "Get Started") {
		t.Errorf("expected ActionURL button to be omitted when ActionURL is empty")
	}
}

func TestEngine_NotFound(t *testing.T) {
	engine, err := NewEngine("")
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}

	_, err = engine.Render(domain.ChannelEmail, "does_not_exist", nil)
	if !errors.Is(err, domain.ErrTemplateNotFound) {
		t.Fatalf("expected ErrTemplateNotFound, got %v", err)
	}
}

func TestEngine_ExternalOverride(t *testing.T) {
	tmp := t.TempDir()
	dir := filepath.Join(tmp, "email", "welcome")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "subject.tmpl"), []byte("Custom {{.AppName}}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "body.txt.tmpl"), []byte("Hello {{.Name}}"), 0o644); err != nil {
		t.Fatal(err)
	}

	engine, err := NewEngine(tmp)
	if err != nil {
		t.Fatalf("NewEngine(external) error = %v", err)
	}

	res, err := engine.Render(domain.ChannelEmail, "welcome", map[string]any{
		"AppName": "CustomApp",
		"Name":    "Bob",
	})
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}
	if res.Subject != "Custom CustomApp" {
		t.Errorf("expected overridden subject, got %q", res.Subject)
	}
	if res.BodyText != "Hello Bob" {
		t.Errorf("expected overridden body, got %q", res.BodyText)
	}
}

func TestEngine_MultiAppFallbackAndCRUD(t *testing.T) {
	ctx := context.Background()
	engine, err := NewEngine("")
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}
	engine.SetStore(NewMemoryStore())

	// 1. Invalid syntax must be rejected before saving.
	_, err = engine.Upsert(ctx, StoredTemplate{
		AppID:    "nutrifit",
		Channel:  domain.ChannelEmail,
		Name:     "broken",
		BodyHTML: "<p>{{.Name</p>",
	})
	if !errors.Is(err, domain.ErrTemplateRender) {
		t.Fatalf("expected ErrTemplateRender for invalid template syntax, got %v", err)
	}

	// 2. Create app-specific Vietnamese template overriding embedded "welcome".
	saved, err := engine.Upsert(ctx, StoredTemplate{
		AppID:    "nutrifit",
		Channel:  domain.ChannelEmail,
		Name:     "welcome",
		Locale:   "vi",
		Subject:  "Chào mừng {{.Name}} đến với NutriFit",
		BodyHTML: "<h1>Xin chào {{.Name}}</h1>",
		BodyText: "Xin chào {{.Name}}",
	})
	if err != nil {
		t.Fatalf("Upsert() error = %v", err)
	}
	if saved.Version != 1 {
		t.Fatalf("expected version 1, got %d", saved.Version)
	}

	// Render for nutrifit/vi hits the DB template.
	res, err := engine.RenderForApp(ctx, "nutrifit", domain.ChannelEmail, "welcome", "vi", map[string]any{"Name": "Danh"})
	if err != nil {
		t.Fatalf("RenderForApp(nutrifit, vi) error = %v", err)
	}
	if res.Subject != "Chào mừng Danh đến với NutriFit" {
		t.Fatalf("unexpected subject: %q", res.Subject)
	}

	// Render for another app ("pazlo") falls back to embedded default "welcome".
	fallbackRes, err := engine.RenderForApp(ctx, "pazlo", domain.ChannelEmail, "welcome", "vi", map[string]any{
		"AppName": "Pazlo",
		"Name":    "Danh",
	})
	if err != nil {
		t.Fatalf("RenderForApp(pazlo) error = %v", err)
	}
	if !strings.Contains(fallbackRes.Subject, "Pazlo") {
		t.Fatalf("expected embedded fallback subject, got %q", fallbackRes.Subject)
	}

	// 3. UpdateByID invalidates cache.
	updated, err := engine.UpdateByID(ctx, StoredTemplate{
		ID:       saved.ID,
		Subject:  "Hello updated {{.Name}}",
		BodyHTML: "<p>Updated {{.Name}}</p>",
	})
	if err != nil || updated.Version != 2 {
		t.Fatalf("UpdateByID() updated=%+v err=%v", updated, err)
	}

	resAfterUpdate, err := engine.RenderForApp(ctx, "nutrifit", domain.ChannelEmail, "welcome", "vi", map[string]any{"Name": "Danh"})
	if err != nil {
		t.Fatalf("RenderForApp after update error = %v", err)
	}
	if resAfterUpdate.Subject != "Hello updated Danh" {
		t.Fatalf("expected cache invalidated subject, got %q", resAfterUpdate.Subject)
	}

	// 4. Delete removes template and falls back cleanly.
	if err := engine.Delete(ctx, saved.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	_, err = engine.GetByID(ctx, saved.ID)
	if !errors.Is(err, domain.ErrTemplateNotFound) {
		t.Fatalf("expected ErrTemplateNotFound after delete, got %v", err)
	}
}
