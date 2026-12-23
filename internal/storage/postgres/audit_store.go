package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/QuDaMyker/notification-service/internal/audit"
)

type sqlExecer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// AuditStore implements audit.Store backed by PostgreSQL.
type AuditStore struct {
	pool *pgxpool.Pool
}

// NewAuditStore creates a PostgreSQL-backed audit store sharing an existing pgxpool.Pool.
func NewAuditStore(pool *pgxpool.Pool) *AuditStore {
	return &AuditStore{pool: pool}
}

// Record inserts an immutable audit log entry.
func (s *AuditStore) Record(ctx context.Context, e audit.Entry) error {
	return insertAuditExec(ctx, s.pool, e)
}

// insertAuditTx inserts an immutable audit log entry inside an existing PostgreSQL transaction.
func insertAuditTx(ctx context.Context, tx pgx.Tx, e audit.Entry) error {
	return insertAuditExec(ctx, tx, e)
}

func insertAuditExec(ctx context.Context, exec sqlExecer, e audit.Entry) error {
	if e.ID == "" {
		e.ID = audit.NewAuditID()
	}
	detailsJSON, err := json.Marshal(e.Details)
	if err != nil || string(detailsJSON) == "null" {
		detailsJSON = []byte("{}")
	}
	createdAt := e.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	const q = `
		INSERT INTO audit_logs (
			id, request_id, trace_id, actor_app_id, actor_key_hash, actor_ip,
			action, resource_type, resource_id, outcome, status_code,
			error, details_json, created_at
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10, $11,
			$12, $13, $14
		)
	`

	_, err = exec.Exec(ctx, q,
		e.ID,
		e.RequestID,
		e.TraceID,
		e.ActorAppID,
		e.ActorKeyHash,
		e.ActorIP,
		e.Action,
		e.ResourceType,
		e.ResourceID,
		e.Outcome,
		e.StatusCode,
		e.Error,
		detailsJSON,
		createdAt,
	)
	return err
}

// List returns paginated audit log entries matching filter, newest first.
func (s *AuditStore) List(ctx context.Context, f audit.Filter) ([]audit.Entry, error) {
	limit := f.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}

	var conds []string
	var args []any
	idx := 1

	if strings.TrimSpace(f.TraceID) != "" {
		conds = append(conds, fmt.Sprintf("trace_id = $%d", idx))
		args = append(args, strings.TrimSpace(f.TraceID))
		idx++
	}
	if strings.TrimSpace(f.Action) != "" {
		conds = append(conds, fmt.Sprintf("action = $%d", idx))
		args = append(args, strings.TrimSpace(f.Action))
		idx++
	}
	if strings.TrimSpace(f.ActorAppID) != "" {
		conds = append(conds, fmt.Sprintf("actor_app_id = $%d", idx))
		args = append(args, strings.TrimSpace(f.ActorAppID))
		idx++
	}
	if strings.TrimSpace(f.ResourceType) != "" {
		conds = append(conds, fmt.Sprintf("resource_type = $%d", idx))
		args = append(args, strings.TrimSpace(f.ResourceType))
		idx++
	}
	if strings.TrimSpace(f.ResourceID) != "" {
		conds = append(conds, fmt.Sprintf("resource_id = $%d", idx))
		args = append(args, strings.TrimSpace(f.ResourceID))
		idx++
	}
	if strings.TrimSpace(f.Outcome) != "" {
		conds = append(conds, fmt.Sprintf("outcome = $%d", idx))
		args = append(args, strings.TrimSpace(f.Outcome))
		idx++
	}

	q := `
		SELECT id, request_id, trace_id, actor_app_id, actor_key_hash, actor_ip,
		       action, resource_type, resource_id, outcome, status_code,
		       error, details_json, created_at
		FROM audit_logs
	`
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	q += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", idx, idx+1)
	args = append(args, limit, offset)

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]audit.Entry, 0, limit)
	for rows.Next() {
		var e audit.Entry
		var detailsRaw []byte
		if err := rows.Scan(
			&e.ID, &e.RequestID, &e.TraceID, &e.ActorAppID, &e.ActorKeyHash, &e.ActorIP,
			&e.Action, &e.ResourceType, &e.ResourceID, &e.Outcome, &e.StatusCode,
			&e.Error, &detailsRaw, &e.CreatedAt,
		); err != nil {
			return nil, err
		}
		if len(detailsRaw) > 0 {
			_ = json.Unmarshal(detailsRaw, &e.Details)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
