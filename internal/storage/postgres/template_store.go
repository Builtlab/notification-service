package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/QuDaMyker/notification-service/internal/audit"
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

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return template.StoredTemplate{}, err
	}

	saved, err := scanTemplateRow(tx.QueryRow(ctx, q,
		t.ID, t.AppID, string(t.Channel), t.Name, t.Locale, t.Description,
		t.Subject, t.BodyHTML, t.BodyText, now,
	))
	if err != nil {
		_ = tx.Rollback(ctx)
		return template.StoredTemplate{}, err
	}

	meta := audit.RequestMetaFromContext(ctx)
	reqID, traceID, actorApp, keyHash, ip := meta.Snapshot()
	if actorApp == "" {
		actorApp = saved.AppID
	}
	statusCode := 201
	if saved.Version > 1 {
		statusCode = 200
	}
	if err := insertAuditTx(ctx, tx, audit.Entry{
		RequestID:    reqID,
		TraceID:      traceID,
		ActorAppID:   actorApp,
		ActorKeyHash: keyHash,
		ActorIP:      ip,
		Action:       audit.ActionTemplateUpsert,
		ResourceType: audit.ResourceTemplate,
		ResourceID:   saved.ID,
		Outcome:      audit.OutcomeSuccess,
		StatusCode:   statusCode,
		Details: map[string]any{
			"app_id":  saved.AppID,
			"channel": saved.Channel,
			"name":    saved.Name,
			"locale":  saved.Locale,
			"version": saved.Version,
		},
		CreatedAt: now,
	}); err != nil {
		_ = tx.Rollback(ctx)
		return template.StoredTemplate{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return template.StoredTemplate{}, err
	}
	meta.MarkRecorded()
	return saved, nil
}

// UpdateByID updates an existing template by ID and increments its version atomically with an audit log.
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

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return template.StoredTemplate{}, err
	}

	updated, err := scanTemplateRow(tx.QueryRow(ctx, q,
		t.ID, t.AppID, string(t.Channel), t.Name, t.Locale, t.Description,
		t.Subject, t.BodyHTML, t.BodyText, now,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		_ = tx.Rollback(ctx)
		return template.StoredTemplate{}, domain.ErrTemplateNotFound
	}
	if err != nil {
		_ = tx.Rollback(ctx)
		return template.StoredTemplate{}, err
	}

	meta := audit.RequestMetaFromContext(ctx)
	reqID, traceID, actorApp, keyHash, ip := meta.Snapshot()
	if actorApp == "" {
		actorApp = updated.AppID
	}
	if err := insertAuditTx(ctx, tx, audit.Entry{
		RequestID:    reqID,
		TraceID:      traceID,
		ActorAppID:   actorApp,
		ActorKeyHash: keyHash,
		ActorIP:      ip,
		Action:       audit.ActionTemplateUpdate,
		ResourceType: audit.ResourceTemplate,
		ResourceID:   updated.ID,
		Outcome:      audit.OutcomeSuccess,
		StatusCode:   200,
		Details: map[string]any{
			"app_id":  updated.AppID,
			"channel": updated.Channel,
			"name":    updated.Name,
			"locale":  updated.Locale,
			"version": updated.Version,
		},
		CreatedAt: now,
	}); err != nil {
		_ = tx.Rollback(ctx)
		return template.StoredTemplate{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return template.StoredTemplate{}, err
	}
	meta.MarkRecorded()
	return updated, nil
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

// Delete removes a template by ID atomically with an audit log entry.
func (s *TemplateStore) Delete(ctx context.Context, id string) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}

	tag, err := tx.Exec(ctx, `DELETE FROM templates WHERE id = $1`, id)
	if err != nil {
		_ = tx.Rollback(ctx)
		return false, err
	}
	if tag.RowsAffected() == 0 {
		_ = tx.Rollback(ctx)
		return false, nil
	}

	meta := audit.RequestMetaFromContext(ctx)
	reqID, traceID, actorApp, keyHash, ip := meta.Snapshot()
	if err := insertAuditTx(ctx, tx, audit.Entry{
		RequestID:    reqID,
		TraceID:      traceID,
		ActorAppID:   actorApp,
		ActorKeyHash: keyHash,
		ActorIP:      ip,
		Action:       audit.ActionTemplateDelete,
		ResourceType: audit.ResourceTemplate,
		ResourceID:   id,
		Outcome:      audit.OutcomeSuccess,
		StatusCode:   204,
		CreatedAt:    time.Now().UTC(),
	}); err != nil {
		_ = tx.Rollback(ctx)
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	meta.MarkRecorded()
	return true, nil
}

func (s *TemplateStore) scanOne(ctx context.Context, query string, args ...any) (template.StoredTemplate, error) {
	return scanTemplateRow(s.pool.QueryRow(ctx, query, args...))
}

func scanTemplateRow(row pgx.Row) (template.StoredTemplate, error) {
	var t template.StoredTemplate
	var chStr string
	err := row.Scan(
		&t.ID, &t.AppID, &chStr, &t.Name, &t.Locale, &t.Description,
		&t.Subject, &t.BodyHTML, &t.BodyText, &t.Version, &t.CreatedAt, &t.UpdatedAt,
	)
	if err != nil {
		return template.StoredTemplate{}, err
	}
	t.Channel = domain.Channel(chStr)
	return t, nil
}
