package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/template"
)

// TemplateStore implements template.Store backed by PostgreSQL.
type TemplateStore struct {
	pool *pgxpool.Pool
}

// NewTemplateStore creates a PostgreSQL-backed template store sharing an existing pgxpool.Pool.
func NewTemplateStore(pool *pgxpool.Pool) *TemplateStore {
	return &TemplateStore{pool: pool}
}

// Upsert inserts a new template or updates an existing one matching (app_id, channel, name, locale),
// incrementing version on conflict.
func (s *TemplateStore) Upsert(ctx context.Context, t template.StoredTemplate) (template.StoredTemplate, error) {
	t.Normalize()
	if t.ID == "" {
		t.ID = template.NewTemplateID()
	}
	now := time.Now().UTC()

	const q = `
		INSERT INTO templates (
			id, app_id, channel, name, locale, description,
			subject, body_html, body_text, version, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, 1, $10, $10
		)
		ON CONFLICT (app_id, channel, name, locale) DO UPDATE SET
			description = EXCLUDED.description,
			subject = EXCLUDED.subject,
			body_html = EXCLUDED.body_html,
			body_text = EXCLUDED.body_text,
			version = templates.version + 1,
			updated_at = EXCLUDED.updated_at
		RETURNING id, app_id, channel, name, locale, description, subject, body_html, body_text, version, created_at, updated_at
	`

	return s.scanOne(ctx, q,
		t.ID, t.AppID, string(t.Channel), t.Name, t.Locale, t.Description,
		t.Subject, t.BodyHTML, t.BodyText, now,
	)
}

// UpdateByID updates an existing template by ID and increments its version.
func (s *TemplateStore) UpdateByID(ctx context.Context, t template.StoredTemplate) (template.StoredTemplate, error) {
	t.Normalize()
	now := time.Now().UTC()

	const q = `
		UPDATE templates
		SET app_id = $2,
		    channel = $3,
		    name = $4,
		    locale = $5,
		    description = $6,
		    subject = $7,
		    body_html = $8,
		    body_text = $9,
		    version = version + 1,
		    updated_at = $10
		WHERE id = $1
		RETURNING id, app_id, channel, name, locale, description, subject, body_html, body_text, version, created_at, updated_at
	`

	updated, err := s.scanOne(ctx, q,
		t.ID, t.AppID, string(t.Channel), t.Name, t.Locale, t.Description,
		t.Subject, t.BodyHTML, t.BodyText, now,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return template.StoredTemplate{}, domain.ErrTemplateNotFound
	}
	return updated, err
}

// GetByID fetches a template by its unique ID.
func (s *TemplateStore) GetByID(ctx context.Context, id string) (template.StoredTemplate, bool, error) {
	const q = `
		SELECT id, app_id, channel, name, locale, description, subject, body_html, body_text, version, created_at, updated_at
		FROM templates
		WHERE id = $1
	`
	out, err := s.scanOne(ctx, q, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return template.StoredTemplate{}, false, nil
	}
	if err != nil {
		return template.StoredTemplate{}, false, err
	}
	return out, true, nil
}

// GetByKey fetches a template by (app_id, channel, name, locale).
func (s *TemplateStore) GetByKey(ctx context.Context, appID string, ch domain.Channel, name, locale string) (template.StoredTemplate, bool, error) {
	const q = `
		SELECT id, app_id, channel, name, locale, description, subject, body_html, body_text, version, created_at, updated_at
		FROM templates
		WHERE app_id = $1 AND channel = $2 AND name = $3 AND locale = $4
	`
	out, err := s.scanOne(ctx, q,
		strings.TrimSpace(appID),
		string(ch),
		strings.TrimSpace(name),
		strings.ToLower(strings.TrimSpace(locale)),
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return template.StoredTemplate{}, false, nil
	}
	if err != nil {
		return template.StoredTemplate{}, false, err
	}
	return out, true, nil
}

// List lists templates optionally filtered by app_id and channel.
func (s *TemplateStore) List(ctx context.Context, appID string, ch domain.Channel) ([]template.StoredTemplate, error) {
	var conds []string
	var args []any
	idx := 1

	if strings.TrimSpace(appID) != "" {
		conds = append(conds, fmt.Sprintf("app_id = $%d", idx))
		args = append(args, strings.TrimSpace(appID))
		idx++
	}
	if ch != "" {
		conds = append(conds, fmt.Sprintf("channel = $%d", idx))
		args = append(args, string(ch))
		idx++
	}

	q := `
		SELECT id, app_id, channel, name, locale, description, subject, body_html, body_text, version, created_at, updated_at
		FROM templates
	`
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	q += " ORDER BY app_id ASC, channel ASC, name ASC, locale ASC"

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]template.StoredTemplate, 0)
	for rows.Next() {
		var t template.StoredTemplate
		var chStr string
		if err := rows.Scan(
			&t.ID, &t.AppID, &chStr, &t.Name, &t.Locale, &t.Description,
			&t.Subject, &t.BodyHTML, &t.BodyText, &t.Version, &t.CreatedAt, &t.UpdatedAt,
		); err != nil {
			return nil, err
		}
		t.Channel = domain.Channel(chStr)
		out = append(out, t)
	}
	return out, rows.Err()
}

// Delete removes a template by ID and returns whether a row was deleted.
func (s *TemplateStore) Delete(ctx context.Context, id string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM templates WHERE id = $1`, id)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *TemplateStore) scanOne(ctx context.Context, query string, args ...any) (template.StoredTemplate, error) {
	var t template.StoredTemplate
	var chStr string
	err := s.pool.QueryRow(ctx, query, args...).Scan(
		&t.ID, &t.AppID, &chStr, &t.Name, &t.Locale, &t.Description,
		&t.Subject, &t.BodyHTML, &t.BodyText, &t.Version, &t.CreatedAt, &t.UpdatedAt,
	)
	if err != nil {
		return template.StoredTemplate{}, err
	}
	t.Channel = domain.Channel(chStr)
	return t, nil
}
