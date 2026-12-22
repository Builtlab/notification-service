package template

import (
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
