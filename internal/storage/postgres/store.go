package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/service"
	"github.com/QuDaMyker/notification-service/migrations"
)

// Store implements service.Store backed by PostgreSQL using pgxpool.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore connects to PostgreSQL, verifies connectivity, and optionally runs embedded migrations.
func NewStore(ctx context.Context, databaseURL string, maxConns int32, autoMigrate bool) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	s := &Store{pool: pool}
	if autoMigrate {
		if err := s.Migrate(ctx); err != nil {
			pool.Close()
			return nil, fmt.Errorf("run postgres migrations: %w", err)
		}
	}
	return s, nil
}

// Close closes the underlying PostgreSQL connection pool.
func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// Pool exposes the underlying pgxpool.Pool so River can share the same database connection pool.
func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

// Ping verifies PostgreSQL connectivity.
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// Migrate executes all embedded SQL migration files in lexical order.
func (s *Store) Migrate(ctx context.Context) error {
	entries, err := fs.ReadDir(migrations.FS, ".")
	if err != nil {
		return err
	}

	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)

	if _, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`); err != nil {
		return err
	}

	for _, name := range files {
		var exists bool
		err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&exists)
		if err != nil {
			return err
		}
		if exists {
			continue
		}

		sqlBytes, err := fs.ReadFile(migrations.FS, name)
		if err != nil {
			return err
		}

		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("apply migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, name); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %s: %w", name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit migration %s: %w", name, err)
		}
	}

	return nil
}

// Save upserts a notification record into PostgreSQL.
func (s *Store) Save(ctx context.Context, rec service.NotificationRecord) error {
	recipientJSON, err := json.Marshal(rec.Recipient)
	if err != nil {
		recipientJSON = []byte("{}")
	}
	metaJSON, err := json.Marshal(rec.Metadata)
	if err != nil || string(metaJSON) == "null" {
		metaJSON = []byte("{}")
	}

	var idempKey *string
	if strings.TrimSpace(rec.IdempotencyKey) != "" {
		k := strings.TrimSpace(rec.IdempotencyKey)
		idempKey = &k
	}

	var payloadJSON []byte
	if rec.Payload != nil {
		if b, err := json.Marshal(rec.Payload); err == nil {
			payloadJSON = b
		}
	}

	const q = `
		INSERT INTO notifications (
			id, trace_id, idempotency_key, app_id, channel,
			recipient_email, recipient_device_token, recipient_phone, recipient_json,
			template, subject, status, provider, provider_message_id,
			attempts, error, metadata_json, payload_json, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9,
			$10, $11, $12, $13, $14,
			$15, $16, $17, $18, $19, $20
		)
		ON CONFLICT (id) DO UPDATE SET
			trace_id = CASE WHEN EXCLUDED.trace_id <> '' THEN EXCLUDED.trace_id ELSE notifications.trace_id END,
			status = EXCLUDED.status,
			delivery_event = CASE WHEN EXCLUDED.status IN ('queued', 'sending', 'sent') THEN '' ELSE notifications.delivery_event END,
			provider = CASE WHEN EXCLUDED.provider <> '' THEN EXCLUDED.provider ELSE notifications.provider END,
			provider_message_id = CASE WHEN EXCLUDED.provider_message_id <> '' THEN EXCLUDED.provider_message_id ELSE notifications.provider_message_id END,
			attempts = GREATEST(notifications.attempts, EXCLUDED.attempts),
			error = EXCLUDED.error,
			subject = CASE WHEN EXCLUDED.subject <> '' THEN EXCLUDED.subject ELSE notifications.subject END,
			metadata_json = CASE WHEN EXCLUDED.metadata_json <> '{}'::jsonb THEN EXCLUDED.metadata_json ELSE notifications.metadata_json END,
			payload_json = COALESCE(EXCLUDED.payload_json, notifications.payload_json),
			updated_at = EXCLUDED.updated_at
	`

	args := []any{
		rec.Result.NotificationID,
		rec.TraceID,
		idempKey,
		rec.AppID,
		string(rec.Result.Channel),
		rec.Recipient.Email,
		rec.Recipient.DeviceToken,
		rec.Recipient.Phone,
		recipientJSON,
		rec.Template,
		rec.Subject,
		string(rec.Result.Status),
		rec.Result.Provider,
		rec.Result.ProviderMessageID,
		rec.Result.Attempts,
		rec.Result.Error,
		metaJSON,
		payloadJSON,
		rec.Result.CreatedAt,
		rec.Result.UpdatedAt,
	}

	// Only write the atomic notification + audit_logs transaction on a FINAL HTTP outcome
	// (queued for async, or sent/failed for sync) so intermediate "sending" states never
	// prematurely record outcome=success before provider delivery finishes.
	if rec.Final {
		if meta := audit.RequestMetaFromContext(ctx); meta != nil && !meta.IsRecorded() {
			tx, err := s.pool.Begin(ctx)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, q, args...); err != nil {
				_ = tx.Rollback(ctx)
				return err
			}
			reqID, traceID, actorApp, keyHash, ip := meta.Snapshot()
			if actorApp == "" {
				actorApp = rec.AppID
			}
			if traceID == "" {
				traceID = rec.TraceID
			}
			outcome := audit.OutcomeSuccess
			statusCode := 200
			switch rec.Result.Status {
			case domain.StatusQueued:
				statusCode = 202
			case domain.StatusFailed:
				outcome = audit.OutcomeFailure
				statusCode = 502
			}
			details := map[string]any{
				"channel":           rec.Result.Channel,
				"template":          rec.Template,
				"status":            rec.Result.Status,
				"provider":          rec.Result.Provider,
				"attempts":          rec.Result.Attempts,
				"idempotency_key":   rec.IdempotencyKey,
				"recipient":         firstRecipientTarget(rec.Recipient),
				"from":              rec.From,
				"from_name":         rec.FromName,
				"idempotent_replay": rec.Result.IdempotentReplay,
			}
			if rec.Result.ProviderMessageID != "" {
				details["provider_message_id"] = rec.Result.ProviderMessageID
			}
			if err := insertAuditTx(ctx, tx, audit.Entry{
				RequestID:    reqID,
				TraceID:      traceID,
				ActorAppID:   actorApp,
				ActorKeyHash: keyHash,
				ActorIP:      ip,
				Action:       audit.ActionNotificationSend,
				ResourceType: audit.ResourceNotification,
				ResourceID:   rec.Result.NotificationID,
				Outcome:      outcome,
				StatusCode:   statusCode,
				Error:        rec.Result.Error,
				Details:      details,
				CreatedAt:    time.Now().UTC(),
			}); err != nil {
				_ = tx.Rollback(ctx)
				return err
			}
			if err := tx.Commit(ctx); err != nil {
				return err
			}
			meta.MarkRecorded()
			return nil
		}
	}

	_, err = s.pool.Exec(ctx, q, args...)
	return err
}

func firstRecipientTarget(r domain.Recipient) string {
	if r.Email != "" {
		return r.Email
	}
	if r.Phone != "" {
		return r.Phone
	}
	if r.DeviceToken != "" {
		return r.DeviceToken
	}
	return ""
}

// RecordAttempt inserts an audit record for a single provider delivery attempt.
func (s *Store) RecordAttempt(ctx context.Context, a service.DeliveryAttempt) error {
	const q = `
		INSERT INTO notification_attempts (
			notification_id, attempt_number, provider, status,
			status_code, retryable, error, duration_ms, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`
	createdAt := a.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	_, err := s.pool.Exec(ctx, q,
		a.NotificationID,
		a.AttemptNumber,
		a.Provider,
		string(a.Status),
		a.StatusCode,
		a.Retryable,
		a.Error,
		a.DurationMs,
		createdAt,
	)
	return err
}

// ListAttempts returns all recorded delivery attempts for a notification, ordered by attempt number.
func (s *Store) ListAttempts(ctx context.Context, notificationID string) ([]service.DeliveryAttempt, error) {
	const q = `
		SELECT notification_id, attempt_number, provider, status,
		       status_code, retryable, error, duration_ms, created_at
		FROM notification_attempts
		WHERE notification_id = $1
		ORDER BY attempt_number ASC, id ASC
	`
	rows, err := s.pool.Query(ctx, q, notificationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]service.DeliveryAttempt, 0)
	for rows.Next() {
		var a service.DeliveryAttempt
		var status string
		if err := rows.Scan(
			&a.NotificationID, &a.AttemptNumber, &a.Provider, &status,
			&a.StatusCode, &a.Retryable, &a.Error, &a.DurationMs, &a.CreatedAt,
		); err != nil {
			return nil, err
		}
		a.Status = domain.Status(status)
		out = append(out, a)
	}
	return out, rows.Err()
}

// GetPayload returns the original notification payload and latest send result for retrying delivery.
func (s *Store) GetPayload(ctx context.Context, id string) (domain.Notification, domain.SendResult, bool, error) {
	const q = `
		SELECT id, trace_id, app_id, channel, recipient_json, template, subject,
		       status, delivery_event, delivered_at, provider, provider_message_id, attempts, error,
		       metadata_json, payload_json, created_at, updated_at
		FROM notifications
		WHERE id = $1
	`
	return s.scanNotificationPayload(ctx, q, id)
}

// GetByProviderMessageID finds a notification by the upstream provider's message ID (e.g. Resend email_id).
func (s *Store) GetByProviderMessageID(ctx context.Context, provider, messageID string) (domain.Notification, domain.SendResult, bool, error) {
	messageID = strings.TrimSpace(messageID)
	if messageID == "" {
		return domain.Notification{}, domain.SendResult{}, false, nil
	}
	provider = strings.TrimSpace(provider)
	if provider != "" {
		const q = `
			SELECT id, trace_id, app_id, channel, recipient_json, template, subject,
			       status, delivery_event, delivered_at, provider, provider_message_id, attempts, error,
			       metadata_json, payload_json, created_at, updated_at
			FROM notifications
			WHERE provider_message_id = $1 AND provider = $2
			ORDER BY updated_at DESC
			LIMIT 1
		`
		return s.scanNotificationPayload(ctx, q, messageID, provider)
	}
	const q = `
		SELECT id, trace_id, app_id, channel, recipient_json, template, subject,
		       status, delivery_event, delivered_at, provider, provider_message_id, attempts, error,
		       metadata_json, payload_json, created_at, updated_at
		FROM notifications
		WHERE provider_message_id = $1
		ORDER BY updated_at DESC
		LIMIT 1
	`
	return s.scanNotificationPayload(ctx, q, messageID)
}

func (s *Store) scanNotificationPayload(ctx context.Context, query string, args ...any) (domain.Notification, domain.SendResult, bool, error) {
	var (
		res           domain.SendResult
		traceID       string
		appID         string
		ch            string
		recipientJSON []byte
		tmpl          string
		subject       string
		status        string
		metaJSON      []byte
		payloadJSON   []byte
	)
	err := s.pool.QueryRow(ctx, query, args...).Scan(
		&res.NotificationID, &traceID, &appID, &ch, &recipientJSON, &tmpl, &subject,
		&status, &res.DeliveryEvent, &res.DeliveredAt, &res.Provider, &res.ProviderMessageID, &res.Attempts, &res.Error,
		&metaJSON, &payloadJSON, &res.CreatedAt, &res.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Notification{}, domain.SendResult{}, false, nil
		}
		return domain.Notification{}, domain.SendResult{}, false, err
	}
	res.Channel = domain.Channel(ch)
	res.Status = domain.Status(status)

	var n domain.Notification
	if len(payloadJSON) > 0 && string(payloadJSON) != "null" {
		if err := json.Unmarshal(payloadJSON, &n); err == nil {
			n.ID = res.NotificationID
			if n.Channel == "" {
				n.Channel = res.Channel
			}
			return n, res, true, nil
		}
	}

	// Best-effort reconstruction for historical rows written before migration 007.
	var recipient domain.Recipient
	_ = json.Unmarshal(recipientJSON, &recipient)
	var metadata map[string]string
	_ = json.Unmarshal(metaJSON, &metadata)

	n = domain.Notification{
		ID:        res.NotificationID,
		TraceID:   traceID,
		AppID:     appID,
		Channel:   res.Channel,
		Recipient: recipient,
		Template:  tmpl,
		Subject:   subject,
		Metadata:  metadata,
		CreatedAt: res.CreatedAt,
	}
	return n, res, true, nil
}

// ApplyDeliveryEvent updates a notification's real delivery status from an async provider webhook.
func (s *Store) ApplyDeliveryEvent(ctx context.Context, notificationID string, status domain.Status, deliveryEvent, errMsg string, deliveredAt *time.Time) error {
	const q = `
		UPDATE notifications
		SET status = CASE WHEN $2 <> '' THEN $2 ELSE status END,
		    delivery_event = CASE WHEN $3 <> '' THEN $3 ELSE delivery_event END,
		    error = CASE WHEN $4 <> '' OR $2 IN ('delivered', 'sent') THEN $4 ELSE error END,
		    delivered_at = COALESCE($5, delivered_at),
		    updated_at = NOW()
		WHERE id = $1
	`
	_, err := s.pool.Exec(ctx, q, notificationID, string(status), deliveryEvent, errMsg, deliveredAt)
	return err
}

// GetMetrics aggregates dashboard KPIs, breakdowns, timeseries, and River queue stats for the given window.
func (s *Store) GetMetrics(ctx context.Context, window time.Duration) (service.MetricsReport, error) {
	now := time.Now().UTC()
	cutoff := now.Add(-window)
	truncUnit := "day"
	if window <= 48*time.Hour {
		truncUnit = "hour"
	}

	report := service.MetricsReport{
		GeneratedAt:     now,
		ByChannel:       make([]service.ChannelMetric, 0),
		ByApp:           make([]service.AppMetric, 0),
		ByProviderDaily: make([]service.ProviderDailyMetric, 0),
		Timeseries:      make([]service.TimeBucketMetric, 0),
	}

	// 1. Summary counts from notifications
	if err := s.pool.QueryRow(ctx, `
		SELECT
			COUNT(*)::bigint,
			COUNT(*) FILTER (WHERE status IN ('sent', 'delivered'))::bigint,
			COUNT(*) FILTER (WHERE status IN ('failed', 'bounced'))::bigint,
			COUNT(*) FILTER (WHERE status = 'queued')::bigint,
			COUNT(*) FILTER (WHERE status = 'sending')::bigint
		FROM notifications
		WHERE created_at >= $1
	`, cutoff).Scan(
		&report.Summary.Total,
		&report.Summary.Sent,
		&report.Summary.Failed,
		&report.Summary.Queued,
		&report.Summary.Sending,
	); err != nil {
		return report, err
	}
	if done := report.Summary.Sent + report.Summary.Failed; done > 0 {
		report.Summary.SuccessRate = float64(report.Summary.Sent) * 100 / float64(done)
	}

	// 2. Average attempt latency
	_ = s.pool.QueryRow(ctx, `
		SELECT COALESCE(AVG(duration_ms), 0)::double precision
		FROM notification_attempts
		WHERE created_at >= $1
	`, cutoff).Scan(&report.Summary.AvgLatencyMs)

	// 3. Active API keys & total templates
	_ = s.pool.QueryRow(ctx, `
		SELECT COUNT(*)::bigint
		FROM service_api_keys
		WHERE revoked_at IS NULL AND (expires_at IS NULL OR expires_at > NOW())
	`).Scan(&report.Summary.ActiveAPIKeys)

	_ = s.pool.QueryRow(ctx, `SELECT COUNT(*)::bigint FROM templates`).Scan(&report.Summary.TotalTemplates)

	// 4. Breakdown by channel
	if rows, err := s.pool.Query(ctx, `
		SELECT channel,
		       COUNT(*)::bigint,
		       COUNT(*) FILTER (WHERE status IN ('sent', 'delivered'))::bigint,
		       COUNT(*) FILTER (WHERE status IN ('failed', 'bounced'))::bigint
		FROM notifications
		WHERE created_at >= $1
		GROUP BY channel
		ORDER BY COUNT(*) DESC
	`, cutoff); err == nil {
		defer rows.Close()
		for rows.Next() {
			var cm service.ChannelMetric
			var ch string
			if err := rows.Scan(&ch, &cm.Total, &cm.Sent, &cm.Failed); err == nil {
				cm.Channel = domain.Channel(ch)
				report.ByChannel = append(report.ByChannel, cm)
			}
		}
	}

	// 5. Breakdown by app_id
	if rows, err := s.pool.Query(ctx, `
		SELECT COALESCE(NULLIF(app_id, ''), 'unknown') AS app,
		       COUNT(*)::bigint,
		       COUNT(*) FILTER (WHERE status IN ('sent', 'delivered'))::bigint,
		       COUNT(*) FILTER (WHERE status IN ('failed', 'bounced'))::bigint
		FROM notifications
		WHERE created_at >= $1
		GROUP BY app
		ORDER BY COUNT(*) DESC
		LIMIT 20
	`, cutoff); err == nil {
		defer rows.Close()
		for rows.Next() {
			var am service.AppMetric
			if err := rows.Scan(&am.AppID, &am.Total, &am.Sent, &am.Failed); err == nil {
				report.ByApp = append(report.ByApp, am)
			}
		}
	}

	// 6. Timeseries buckets
	if rows, err := s.pool.Query(ctx, `
		SELECT date_trunc($1, created_at) AS bucket,
		       COUNT(*)::bigint,
		       COUNT(*) FILTER (WHERE status IN ('sent', 'delivered'))::bigint,
		       COUNT(*) FILTER (WHERE status IN ('failed', 'bounced'))::bigint
		FROM notifications
		WHERE created_at >= $2
		GROUP BY bucket
		ORDER BY bucket ASC
	`, truncUnit, cutoff); err == nil {
		defer rows.Close()
		for rows.Next() {
			var tb service.TimeBucketMetric
			if err := rows.Scan(&tb.Bucket, &tb.Total, &tb.Sent, &tb.Failed); err == nil {
				report.Timeseries = append(report.Timeseries, tb)
			}
		}
	}

	// 6b. Daily delivery breakdown by provider (from notification_attempts so daily quotas reflect actual delivery day)
	if rows, err := s.pool.Query(ctx, `
		SELECT TO_CHAR(date_trunc('day', created_at AT TIME ZONE 'UTC'), 'YYYY-MM-DD') AS day,
		       COALESCE(NULLIF(provider, ''), 'unknown') AS prov,
		       COUNT(*)::bigint,
		       COUNT(*) FILTER (WHERE status = 'sent')::bigint,
		       COUNT(*) FILTER (WHERE status = 'failed')::bigint
		FROM notification_attempts
		WHERE created_at >= $1
		GROUP BY day, prov
		ORDER BY day DESC, COUNT(*) FILTER (WHERE status = 'sent') DESC, prov ASC
	`, cutoff); err == nil {
		defer rows.Close()
		for rows.Next() {
			var pm service.ProviderDailyMetric
			if err := rows.Scan(&pm.Day, &pm.Provider, &pm.Total, &pm.Sent, &pm.Failed); err == nil {
				report.ByProviderDaily = append(report.ByProviderDaily, pm)
			}
		}
	}

	// 7. River queue state counts (best-effort; river_job exists when BROKER_DRIVER=river)
	if rows, err := s.pool.Query(ctx, `
		SELECT state::text, COUNT(*)::bigint
		FROM river_job
		GROUP BY state
	`); err == nil {
		defer rows.Close()
		for rows.Next() {
			var st string
			var cnt int64
			if err := rows.Scan(&st, &cnt); err == nil {
				switch st {
				case "available":
					report.Queue.Available = cnt
				case "scheduled":
					report.Queue.Scheduled = cnt
				case "running":
					report.Queue.Running = cnt
				case "retryable":
					report.Queue.Retryable = cnt
				case "completed":
					report.Queue.Completed = cnt
				case "discarded":
					report.Queue.Discarded = cnt
				case "cancelled":
					report.Queue.Cancelled = cnt
				}
			}
		}
	}

	return report, nil
}

// GetByID retrieves a notification's latest status by ID.
func (s *Store) GetByID(ctx context.Context, id string) (domain.SendResult, bool, error) {
	const q = `
		SELECT id, channel, provider, provider_message_id, status, delivery_event, delivered_at, attempts, error, created_at, updated_at
		FROM notifications
		WHERE id = $1
	`
	return s.scanSendResult(ctx, q, id)
}

// GetByIdempotencyKey retrieves a notification's latest status by its idempotency key.
func (s *Store) GetByIdempotencyKey(ctx context.Context, key string) (domain.SendResult, bool, error) {
	if strings.TrimSpace(key) == "" {
		return domain.SendResult{}, false, nil
	}
	const q = `
		SELECT id, channel, provider, provider_message_id, status, delivery_event, delivered_at, attempts, error, created_at, updated_at
		FROM notifications
		WHERE idempotency_key = $1
	`
	return s.scanSendResult(ctx, q, strings.TrimSpace(key))
}

func (s *Store) scanSendResult(ctx context.Context, query string, arg any) (domain.SendResult, bool, error) {
	var res domain.SendResult
	var ch, status string
	err := s.pool.QueryRow(ctx, query, arg).Scan(
		&res.NotificationID,
		&ch,
		&res.Provider,
		&res.ProviderMessageID,
		&status,
		&res.DeliveryEvent,
		&res.DeliveredAt,
		&res.Attempts,
		&res.Error,
		&res.CreatedAt,
		&res.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.SendResult{}, false, nil
	}
	if err != nil {
		return domain.SendResult{}, false, err
	}
	res.Channel = domain.Channel(ch)
	res.Status = domain.Status(status)
	return res, true, nil
}

// List returns paginated notification history filtered by app_id, channel, and status.
func (s *Store) List(ctx context.Context, filter service.ListFilter) ([]service.NotificationSummary, error) {
	limit := filter.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var conds []string
	var args []any
	argIdx := 1

	if filter.TraceID != "" {
		conds = append(conds, fmt.Sprintf("trace_id = $%d", argIdx))
		args = append(args, filter.TraceID)
		argIdx++
	}
	if filter.AppID != "" {
		conds = append(conds, fmt.Sprintf("app_id = $%d", argIdx))
		args = append(args, filter.AppID)
		argIdx++
	}
	if filter.Channel != "" {
		conds = append(conds, fmt.Sprintf("channel = $%d", argIdx))
		args = append(args, string(filter.Channel))
		argIdx++
	}
	if filter.Status != "" {
		conds = append(conds, fmt.Sprintf("status = $%d", argIdx))
		args = append(args, string(filter.Status))
		argIdx++
	}
	if filter.Provider != "" {
		conds = append(conds, fmt.Sprintf("provider = $%d", argIdx))
		args = append(args, filter.Provider)
		argIdx++
	}

	q := `
		SELECT id, trace_id, app_id, channel, recipient_email, recipient_phone, template, subject,
		       status, delivery_event, delivered_at, provider, provider_message_id, attempts, error, created_at, updated_at
		FROM notifications
	`
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	q += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", argIdx, argIdx+1)
	args = append(args, limit, offset)

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]service.NotificationSummary, 0, limit)
	for rows.Next() {
		var item service.NotificationSummary
		var ch, status string
		if err := rows.Scan(
			&item.NotificationID,
			&item.TraceID,
			&item.AppID,
			&ch,
			&item.RecipientEmail,
			&item.RecipientPhone,
			&item.Template,
			&item.Subject,
			&status,
			&item.DeliveryEvent,
			&item.DeliveredAt,
			&item.Provider,
			&item.ProviderMessageID,
			&item.Attempts,
			&item.Error,
			&item.CreatedAt,
			&item.UpdatedAt,
		); err != nil {
			return nil, err
		}
		item.Channel = domain.Channel(ch)
		item.Status = domain.Status(status)
		out = append(out, item)
	}
	return out, rows.Err()
}

// ListBatches aggregates notifications by trace_id so operators can inspect per-batch
// sent/failed/queued totals and target retries to a specific batch.
func (s *Store) ListBatches(ctx context.Context, filter service.BatchFilter) ([]service.BatchSummary, error) {
	limit := filter.Limit
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var conds = []string{"trace_id <> ''"}
	var args []any
	argIdx := 1

	if filter.AppID != "" {
		conds = append(conds, fmt.Sprintf("app_id = $%d", argIdx))
		args = append(args, filter.AppID)
		argIdx++
	}
	if filter.Template != "" {
		conds = append(conds, fmt.Sprintf("template = $%d", argIdx))
		args = append(args, filter.Template)
		argIdx++
	}

	q := fmt.Sprintf(`
		SELECT
			trace_id,
			COALESCE(MAX(app_id), '') AS app_id,
			COALESCE(MAX(template), '') AS template,
			COALESCE(MAX(subject), '') AS subject,
			COALESCE(MAX(channel), 'email') AS channel,
			COUNT(*)::bigint AS total,
			COUNT(*) FILTER (WHERE status IN ('sent', 'delivered'))::bigint AS sent,
			COUNT(*) FILTER (WHERE status IN ('failed', 'bounced'))::bigint AS failed,
			COUNT(*) FILTER (WHERE status = 'queued')::bigint AS queued,
			COUNT(*) FILTER (WHERE status = 'sending')::bigint AS sending,
			MIN(created_at) AS created_at,
			MAX(updated_at) AS updated_at
		FROM notifications
		WHERE %s
		GROUP BY trace_id
		ORDER BY MAX(created_at) DESC
		LIMIT $%d OFFSET $%d
	`, strings.Join(conds, " AND "), argIdx, argIdx+1)
	args = append(args, limit, offset)

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]service.BatchSummary, 0, limit)
	for rows.Next() {
		var b service.BatchSummary
		var ch string
		if err := rows.Scan(
			&b.TraceID, &b.AppID, &b.Template, &b.Subject, &ch,
			&b.Total, &b.Sent, &b.Failed, &b.Queued, &b.Sending,
			&b.CreatedAt, &b.UpdatedAt,
		); err != nil {
			return nil, err
		}
		b.Channel = domain.Channel(ch)
		out = append(out, b)
	}
	return out, rows.Err()
}
