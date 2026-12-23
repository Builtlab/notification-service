package template

import (
	"bytes"
	"context"
	"fmt"
	htmltmpl "html/template"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	texttmpl "text/template"

	"github.com/QuDaMyker/notification-service/internal/domain"
	embeddedtemplates "github.com/QuDaMyker/notification-service/templates"
)

// RenderedContent is the rendered output of a notification template.
type RenderedContent struct {
	Subject  string `json:"subject,omitempty"`
	BodyText string `json:"body_text,omitempty"`
	BodyHTML string `json:"body_html,omitempty"`
}

// Info describes an available template (from DB, external dir, or embedded defaults).
type Info struct {
	ID          string         `json:"id,omitempty"`
	AppID       string         `json:"app_id"`
	Channel     domain.Channel `json:"channel"`
	Name        string         `json:"name"`
	Locale      string         `json:"locale"`
	Description string         `json:"description,omitempty"`
	Version     int            `json:"version,omitempty"`
	HasHTML     bool           `json:"has_html"`
	HasText     bool           `json:"has_text"`
	Source      string         `json:"source"`
}

type compiledTemplate struct {
	info    Info
	subject *texttmpl.Template
	text    *texttmpl.Template
	html    *htmltmpl.Template
}

// Engine compiles and renders channel-scoped notification templates.
// Resolution order:
//  1. Dynamic Store (PostgreSQL / Memory): (appID, channel, name, locale)
//  2. Dynamic Store fallback locale: (appID, channel, name, "en")
//  3. Dynamic Store shared app: ("shared", channel, name, locale)
//  4. Dynamic Store shared default locale: ("shared", channel, name, "en")
//  5. File-based templates (TEMPLATES_DIR overlay -> embedded defaults)
type Engine struct {
	mu        sync.RWMutex
	templates map[string]*compiledTemplate // static file templates, key: "<channel>/<name>"
	cache     map[string]*compiledTemplate // compiled dynamic templates, key: "appID|channel|name|locale"
	store     Store
}

// NewEngine loads embedded templates and optionally overlays templates from externalDir.
func NewEngine(externalDir string) (*Engine, error) {
	e := &Engine{
		templates: make(map[string]*compiledTemplate),
		cache:     make(map[string]*compiledTemplate),
	}

	if err := e.loadFS(embeddedtemplates.FS, "embedded"); err != nil {
		return nil, fmt.Errorf("load embedded templates: %w", err)
	}

	if strings.TrimSpace(externalDir) != "" {
		if err := e.loadFS(os.DirFS(externalDir), "external"); err != nil {
			return nil, fmt.Errorf("load external templates from %q: %w", externalDir, err)
		}
	}

	return e, nil
}

// SetStore attaches a dynamic template store (PostgreSQL or MemoryStore) to the engine.
func (e *Engine) SetStore(store Store) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.store = store
	e.cache = make(map[string]*compiledTemplate)
}

// ValidateSource compiles subject, bodyHTML, and bodyText to catch template syntax errors before saving.
func ValidateSource(subject, bodyHTML, bodyText string) error {
	if strings.TrimSpace(subject) == "" && strings.TrimSpace(bodyHTML) == "" && strings.TrimSpace(bodyText) == "" {
		return fmt.Errorf("%w: at least one of subject, body_html, or body_text is required", domain.ErrInvalidInput)
	}
	_, err := compileSource(Info{}, subject, bodyHTML, bodyText)
	return err
}

// PreviewSource compiles and executes draft template strings without persisting them.
func PreviewSource(subject, bodyHTML, bodyText string, data map[string]any) (RenderedContent, error) {
	ct, err := compileSource(Info{Name: "draft"}, subject, bodyHTML, bodyText)
	if err != nil {
		return RenderedContent{}, err
	}
	return executeCompiled(ct, "draft", data)
}

// Upsert validates, persists, and refreshes the cache for a dynamic template.
func (e *Engine) Upsert(ctx context.Context, t StoredTemplate) (StoredTemplate, error) {
	e.mu.RLock()
	store := e.store
	e.mu.RUnlock()
	if store == nil {
		return StoredTemplate{}, fmt.Errorf("%w: dynamic template store is not configured", domain.ErrProviderNotConfigured)
	}

	t.Normalize()
	if !t.Channel.IsValid() {
		return StoredTemplate{}, fmt.Errorf("%w: %q", domain.ErrUnsupportedChannel, t.Channel)
	}
	if t.Name == "" {
		return StoredTemplate{}, fmt.Errorf("%w: template name is required", domain.ErrInvalidInput)
	}
	if err := ValidateSource(t.Subject, t.BodyHTML, t.BodyText); err != nil {
		return StoredTemplate{}, err
	}

	saved, err := store.Upsert(ctx, t)
	if err != nil {
		return StoredTemplate{}, err
	}
	e.invalidateCacheKey(saved.AppID, saved.Channel, saved.Name, saved.Locale)
	return saved, nil
}

// UpdateByID validates, updates an existing stored template by ID, and invalidates its cache entry.
func (e *Engine) UpdateByID(ctx context.Context, t StoredTemplate) (StoredTemplate, error) {
	e.mu.RLock()
	store := e.store
	e.mu.RUnlock()
	if store == nil {
		return StoredTemplate{}, fmt.Errorf("%w: dynamic template store is not configured", domain.ErrProviderNotConfigured)
	}
	if strings.TrimSpace(t.ID) == "" {
		return StoredTemplate{}, fmt.Errorf("%w: template id is required", domain.ErrInvalidInput)
	}

	prev, ok, err := store.GetByID(ctx, t.ID)
	if err != nil {
		return StoredTemplate{}, err
	}
	if !ok {
		return StoredTemplate{}, domain.ErrTemplateNotFound
	}

	if strings.TrimSpace(t.AppID) == "" {
		t.AppID = prev.AppID
	}
	if t.Channel == "" {
		t.Channel = prev.Channel
	}
	if strings.TrimSpace(t.Name) == "" {
		t.Name = prev.Name
	}
	if strings.TrimSpace(t.Locale) == "" {
		t.Locale = prev.Locale
	}
	t.Normalize()

	if !t.Channel.IsValid() {
		return StoredTemplate{}, fmt.Errorf("%w: %q", domain.ErrUnsupportedChannel, t.Channel)
	}
	if err := ValidateSource(t.Subject, t.BodyHTML, t.BodyText); err != nil {
		return StoredTemplate{}, err
	}

	updated, err := store.UpdateByID(ctx, t)
	if err != nil {
		return StoredTemplate{}, err
	}
	e.invalidateCacheKey(prev.AppID, prev.Channel, prev.Name, prev.Locale)
	e.invalidateCacheKey(updated.AppID, updated.Channel, updated.Name, updated.Locale)
	return updated, nil
}

// GetByID retrieves a stored template by ID.
func (e *Engine) GetByID(ctx context.Context, id string) (StoredTemplate, error) {
	e.mu.RLock()
	store := e.store
	e.mu.RUnlock()
	if store == nil {
		return StoredTemplate{}, domain.ErrTemplateNotFound
	}
	t, ok, err := store.GetByID(ctx, id)
	if err != nil {
		return StoredTemplate{}, err
	}
	if !ok {
		return StoredTemplate{}, domain.ErrTemplateNotFound
	}
	return t, nil
}

// Delete removes a stored template by ID and invalidates its cache entry.
func (e *Engine) Delete(ctx context.Context, id string) error {
	e.mu.RLock()
	store := e.store
	e.mu.RUnlock()
	if store == nil {
		return domain.ErrTemplateNotFound
	}
	prev, ok, err := store.GetByID(ctx, id)
	if err != nil {
		return err
	}
	if !ok {
		return domain.ErrTemplateNotFound
	}
	deleted, err := store.Delete(ctx, id)
	if err != nil {
		return err
	}
	if !deleted {
		return domain.ErrTemplateNotFound
	}
	e.invalidateCacheKey(prev.AppID, prev.Channel, prev.Name, prev.Locale)
	return nil
}

// Render executes the named template for the given channel (shared/en fallback).
func (e *Engine) Render(ch domain.Channel, name string, data map[string]any) (RenderedContent, error) {
	return e.RenderForApp(context.Background(), SharedAppID, ch, name, DefaultLocale, data)
}

// RenderForApp resolves a template using multi-app + locale fallback and executes it.
func (e *Engine) RenderForApp(ctx context.Context, appID string, ch domain.Channel, name, locale string, data map[string]any) (RenderedContent, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		appID = SharedAppID
	}
	locale = strings.ToLower(strings.TrimSpace(locale))
	if locale == "" {
		locale = DefaultLocale
	}
	name = strings.TrimSpace(name)

	if ct, ok, err := e.resolveDynamic(ctx, appID, ch, name, locale); err != nil {
		return RenderedContent{}, err
	} else if ok {
		return executeCompiled(ct, storeCompositeKey(appID, ch, name, locale), data)
	}

	key := templateKey(ch, name)
	e.mu.RLock()
	ct, ok := e.templates[key]
	e.mu.RUnlock()
	if !ok {
		return RenderedContent{}, fmt.Errorf("%w: %s", domain.ErrTemplateNotFound, key)
	}
	return executeCompiled(ct, key, data)
}

// List returns metadata for all static file templates (embedded + external).
func (e *Engine) List() []Info {
	infos, _ := e.ListAll(context.Background(), "", "")
	return infos
}

// ListAll returns metadata for both dynamic store templates and static file templates,
// optionally filtered by appID and channel.
func (e *Engine) ListAll(ctx context.Context, appID string, ch domain.Channel) ([]Info, error) {
	e.mu.RLock()
	store := e.store
	static := make([]Info, 0, len(e.templates))
	for _, ct := range e.templates {
		if appID != "" && appID != SharedAppID {
			continue
		}
		if ch != "" && ct.info.Channel != ch {
			continue
		}
		static = append(static, ct.info)
	}
	e.mu.RUnlock()

	out := make([]Info, 0, len(static))
	if store != nil {
		stored, err := store.List(ctx, appID, ch)
		if err != nil {
			return nil, err
		}
		for _, t := range stored {
			out = append(out, Info{
				ID:          t.ID,
				AppID:       t.AppID,
				Channel:     t.Channel,
				Name:        t.Name,
				Locale:      t.Locale,
				Description: t.Description,
				Version:     t.Version,
				HasHTML:     strings.TrimSpace(t.BodyHTML) != "",
				HasText:     strings.TrimSpace(t.BodyText) != "",
				Source:      "database",
			})
		}
	}
	out = append(out, static...)

	sort.Slice(out, func(i, j int) bool {
		if out[i].AppID != out[j].AppID {
			return out[i].AppID < out[j].AppID
		}
		if out[i].Channel != out[j].Channel {
			return out[i].Channel < out[j].Channel
		}
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		if out[i].Locale != out[j].Locale {
			return out[i].Locale < out[j].Locale
		}
		return out[i].Source < out[j].Source
	})
	return out, nil
}

func (e *Engine) resolveDynamic(ctx context.Context, appID string, ch domain.Channel, name, locale string) (*compiledTemplate, bool, error) {
	e.mu.RLock()
	store := e.store
	e.mu.RUnlock()
	if store == nil {
		return nil, false, nil
	}

	candidates := [][2]string{{appID, locale}}
	if locale != DefaultLocale {
		candidates = append(candidates, [2]string{appID, DefaultLocale})
	}
	if appID != SharedAppID {
		candidates = append(candidates, [2]string{SharedAppID, locale})
		if locale != DefaultLocale {
			candidates = append(candidates, [2]string{SharedAppID, DefaultLocale})
		}
	}

	for _, c := range candidates {
		cApp, cLoc := c[0], c[1]
		cacheKey := storeCompositeKey(cApp, ch, name, cLoc)

		e.mu.RLock()
		if cached, ok := e.cache[cacheKey]; ok {
			e.mu.RUnlock()
			return cached, true, nil
		}
		e.mu.RUnlock()

		stored, ok, err := store.GetByKey(ctx, cApp, ch, name, cLoc)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			continue
		}

		ct, err := compileSource(Info{
			ID:      stored.ID,
			AppID:   stored.AppID,
			Channel: stored.Channel,
			Name:    stored.Name,
			Locale:  stored.Locale,
			Version: stored.Version,
			HasHTML: strings.TrimSpace(stored.BodyHTML) != "",
			HasText: strings.TrimSpace(stored.BodyText) != "",
			Source:  "database",
		}, stored.Subject, stored.BodyHTML, stored.BodyText)
		if err != nil {
			return nil, false, err
		}

		e.mu.Lock()
		e.cache[cacheKey] = ct
		e.mu.Unlock()
		return ct, true, nil
	}

	return nil, false, nil
}

func (e *Engine) invalidateCacheKey(appID string, ch domain.Channel, name, locale string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.cache, storeCompositeKey(appID, ch, name, locale))
}

func compileSource(info Info, subject, bodyHTML, bodyText string) (*compiledTemplate, error) {
	ct := &compiledTemplate{info: info}
	if strings.TrimSpace(subject) != "" {
		t, err := texttmpl.New("subject").Option("missingkey=zero").Parse(subject)
		if err != nil {
			return nil, fmt.Errorf("%w: parse subject: %v", domain.ErrTemplateRender, err)
		}
		ct.subject = t
	}
	if strings.TrimSpace(bodyText) != "" {
		t, err := texttmpl.New("body_txt").Option("missingkey=zero").Parse(bodyText)
		if err != nil {
			return nil, fmt.Errorf("%w: parse body_text: %v", domain.ErrTemplateRender, err)
		}
		ct.text = t
		ct.info.HasText = true
	}
	if strings.TrimSpace(bodyHTML) != "" {
		t, err := htmltmpl.New("body_html").Option("missingkey=zero").Parse(bodyHTML)
		if err != nil {
			return nil, fmt.Errorf("%w: parse body_html: %v", domain.ErrTemplateRender, err)
		}
		ct.html = t
		ct.info.HasHTML = true
	}
	return ct, nil
}

func executeCompiled(ct *compiledTemplate, key string, data map[string]any) (RenderedContent, error) {
	if data == nil {
		data = map[string]any{}
	}
	var out RenderedContent
	if ct.subject != nil {
		var buf bytes.Buffer
		if err := ct.subject.Execute(&buf, data); err != nil {
			return RenderedContent{}, fmt.Errorf("%w: subject %s: %v", domain.ErrTemplateRender, key, err)
		}
		out.Subject = strings.TrimSpace(buf.String())
	}
	if ct.text != nil {
		var buf bytes.Buffer
		if err := ct.text.Execute(&buf, data); err != nil {
			return RenderedContent{}, fmt.Errorf("%w: text %s: %v", domain.ErrTemplateRender, key, err)
		}
		out.BodyText = strings.TrimSpace(buf.String())
	}
	if ct.html != nil {
		var buf bytes.Buffer
		if err := ct.html.Execute(&buf, data); err != nil {
			return RenderedContent{}, fmt.Errorf("%w: html %s: %v", domain.ErrTemplateRender, key, err)
		}
		out.BodyHTML = strings.TrimSpace(buf.String())
	}
	return out, nil
}

func (e *Engine) loadFS(fsys fs.FS, source string) error {
	channelDirs, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return err
	}

	for _, chEntry := range channelDirs {
		if !chEntry.IsDir() {
			continue
		}
		ch := domain.Channel(chEntry.Name())
		if !ch.IsValid() {
			continue
		}

		tmplDirs, err := fs.ReadDir(fsys, chEntry.Name())
		if err != nil {
			return err
		}

		for _, tEntry := range tmplDirs {
			if !tEntry.IsDir() {
				continue
			}
			ct, err := compileDir(fsys, ch, tEntry.Name(), source)
			if err != nil {
				return err
			}
			if ct != nil {
				e.mu.Lock()
				e.templates[templateKey(ch, tEntry.Name())] = ct
				e.mu.Unlock()
			}
		}
	}
	return nil
}

func compileDir(fsys fs.FS, ch domain.Channel, name, source string) (*compiledTemplate, error) {
	dir := path.Join(string(ch), name)
	var subject, bodyText, bodyHTML string
	if raw, err := fs.ReadFile(fsys, path.Join(dir, "subject.tmpl")); err == nil {
		subject = string(raw)
	}
	if raw, err := fs.ReadFile(fsys, path.Join(dir, "body.txt.tmpl")); err == nil {
		bodyText = string(raw)
	}
	if raw, err := fs.ReadFile(fsys, path.Join(dir, "body.html.tmpl")); err == nil {
		bodyHTML = string(raw)
	}
	if subject == "" && bodyText == "" && bodyHTML == "" {
		return nil, nil
	}

	return compileSource(Info{
		AppID:   SharedAppID,
		Channel: ch,
		Name:    name,
		Locale:  DefaultLocale,
		Source:  source,
	}, subject, bodyHTML, bodyText)
}

func templateKey(ch domain.Channel, name string) string {
	return string(ch) + "/" + strings.TrimSpace(name)
}
