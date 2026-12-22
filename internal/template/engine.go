package template

import (
	"bytes"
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

// Info describes an available template.
type Info struct {
	Channel domain.Channel `json:"channel"`
	Name    string         `json:"name"`
	HasHTML bool           `json:"has_html"`
	HasText bool           `json:"has_text"`
	Source  string         `json:"source"`
}

type compiledTemplate struct {
	info    Info
	subject *texttmpl.Template
	text    *texttmpl.Template
	html    *htmltmpl.Template
}

// Engine compiles and renders channel-scoped notification templates.
// Templates are loaded from embedded FS first and optionally overlaid from an external directory.
type Engine struct {
	mu        sync.RWMutex
	templates map[string]*compiledTemplate // key: "<channel>/<name>"
}

// NewEngine loads embedded templates and optionally overlays templates from externalDir.
func NewEngine(externalDir string) (*Engine, error) {
	e := &Engine{
		templates: make(map[string]*compiledTemplate),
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

// Render executes the named template for the given channel with the provided data map.
func (e *Engine) Render(ch domain.Channel, name string, data map[string]any) (RenderedContent, error) {
	key := templateKey(ch, name)

	e.mu.RLock()
	ct, ok := e.templates[key]
	e.mu.RUnlock()
	if !ok {
		return RenderedContent{}, fmt.Errorf("%w: %s", domain.ErrTemplateNotFound, key)
	}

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

// List returns metadata for all loaded templates sorted by channel and name.
func (e *Engine) List() []Info {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]Info, 0, len(e.templates))
	for _, ct := range e.templates {
		out = append(out, ct.info)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Channel != out[j].Channel {
			return out[i].Channel < out[j].Channel
		}
		return out[i].Name < out[j].Name
	})
	return out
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
	ct := &compiledTemplate{
		info: Info{
			Channel: ch,
			Name:    name,
			Source:  source,
		},
	}

	if raw, err := fs.ReadFile(fsys, path.Join(dir, "subject.tmpl")); err == nil {
		t, err := texttmpl.New("subject").Option("missingkey=zero").Parse(string(raw))
		if err != nil {
			return nil, fmt.Errorf("parse %s/subject.tmpl: %w", dir, err)
		}
		ct.subject = t
	}

	if raw, err := fs.ReadFile(fsys, path.Join(dir, "body.txt.tmpl")); err == nil {
		t, err := texttmpl.New("body_txt").Option("missingkey=zero").Parse(string(raw))
		if err != nil {
			return nil, fmt.Errorf("parse %s/body.txt.tmpl: %w", dir, err)
		}
		ct.text = t
		ct.info.HasText = true
	}

	if raw, err := fs.ReadFile(fsys, path.Join(dir, "body.html.tmpl")); err == nil {
		t, err := htmltmpl.New("body_html").Option("missingkey=zero").Parse(string(raw))
		if err != nil {
			return nil, fmt.Errorf("parse %s/body.html.tmpl: %w", dir, err)
		}
		ct.html = t
		ct.info.HasHTML = true
	}

	if ct.subject == nil && ct.text == nil && ct.html == nil {
		return nil, nil
	}
	return ct, nil
}

func templateKey(ch domain.Channel, name string) string {
	return string(ch) + "/" + strings.TrimSpace(name)
}
