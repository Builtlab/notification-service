package postgres

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/QuDaMyker/notification-service/internal/apikey"
)

// APIKeyStore implements apikey.Store backed by PostgreSQL.
type APIKeyStore struct {
	pool *pgxpool.Pool
}

// NewAPIKeyStore creates a PostgreSQL-backed service API key store.
func NewAPIKeyStore(pool *pgxpool.Pool) *APIKeyStore {
	return &APIKeyStore{pool: pool}
}

func (s *APIKeyStore) Create(ctx context.Context, k apikey.ServiceKey) (apikey.ServiceKey, error) {
	const q = `
		INSERT INTO service_api_keys (
			id, app_id, name, key_prefix, key_hash, scopes,
			default_from, default_from_name, allowed_from_names,
			rate_limit_rps, rate_limit_burst,
			expires_at, revoked_at, last_used_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
		RETURNING id, app_id, name, key_prefix, key_hash, scopes,
		          default_from, default_from_name, allowed_from_names,
		          rate_limit_rps, rate_limit_burst,
		          expires_at, revoked_at, last_used_at, created_at, updated_at
	`
	allowed := k.AllowedFromNames
	if allowed == nil {
		allowed = []string{}
	}
	return scanAPIKey(s.pool.QueryRow(ctx, q,
		k.ID, k.AppID, k.Name, k.KeyPrefix, k.KeyHash, k.Scopes,
		k.DefaultFrom, k.DefaultFromName, allowed,
		k.RateLimitRPS, k.RateLimitBurst,
		k.ExpiresAt, k.RevokedAt, k.LastUsedAt, k.CreatedAt, k.UpdatedAt,
	))
}

func (s *APIKeyStore) FindByHash(ctx context.Context, keyHash string) (apikey.ServiceKey, bool, error) {
	const q = `
		SELECT id, app_id, name, key_prefix, key_hash, scopes,
		       default_from, default_from_name, allowed_from_names,
		       rate_limit_rps, rate_limit_burst,
		       expires_at, revoked_at, last_used_at, created_at, updated_at
		FROM service_api_keys
		WHERE key_hash = $1
	`
	k, err := scanAPIKey(s.pool.QueryRow(ctx, q, keyHash))
	if errors.Is(err, pgx.ErrNoRows) {
		return apikey.ServiceKey{}, false, nil
	}
	if err != nil {
		return apikey.ServiceKey{}, false, err
	}
	return k, true, nil
}

func (s *APIKeyStore) GetByID(ctx context.Context, id string) (apikey.ServiceKey, bool, error) {
	const q = `
		SELECT id, app_id, name, key_prefix, key_hash, scopes,
		       default_from, default_from_name, allowed_from_names,
		       rate_limit_rps, rate_limit_burst,
		       expires_at, revoked_at, last_used_at, created_at, updated_at
		FROM service_api_keys
		WHERE id = $1
	`
	k, err := scanAPIKey(s.pool.QueryRow(ctx, q, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return apikey.ServiceKey{}, false, nil
	}
	if err != nil {
		return apikey.ServiceKey{}, false, err
	}
	return k, true, nil
}

func (s *APIKeyStore) List(ctx context.Context, appID string) ([]apikey.ServiceKey, error) {
	var (
		rows pgx.Rows
		err  error
	)
	if strings.TrimSpace(appID) != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT id, app_id, name, key_prefix, key_hash, scopes,
			       default_from, default_from_name, allowed_from_names,
			       rate_limit_rps, rate_limit_burst,
			       expires_at, revoked_at, last_used_at, created_at, updated_at
			FROM service_api_keys
			WHERE app_id = $1
			ORDER BY created_at DESC
		`, strings.TrimSpace(appID))
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT id, app_id, name, key_prefix, key_hash, scopes,
			       default_from, default_from_name, allowed_from_names,
			       rate_limit_rps, rate_limit_burst,
			       expires_at, revoked_at, last_used_at, created_at, updated_at
			FROM service_api_keys
			ORDER BY created_at DESC
		`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]apikey.ServiceKey, 0)
	for rows.Next() {
		k, err := scanAPIKey(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

func (s *APIKeyStore) Update(ctx context.Context, id string, in apikey.UpdateInput) (apikey.ServiceKey, error) {
	const q = `
		UPDATE service_api_keys
		SET name = CASE WHEN $2 <> '' THEN $2 ELSE name END,
		    scopes = COALESCE($3, scopes),
		    default_from = CASE WHEN $4 <> '' THEN $4 ELSE default_from END,
		    default_from_name = CASE WHEN $5 <> '' THEN $5 ELSE default_from_name END,
		    allowed_from_names = COALESCE($6, allowed_from_names),
		    rate_limit_rps = COALESCE($7, rate_limit_rps),
		    rate_limit_burst = COALESCE($8, rate_limit_burst),
		    expires_at = COALESCE($9, expires_at),
		    updated_at = $10
		WHERE id = $1
		RETURNING id, app_id, name, key_prefix, key_hash, scopes,
		          default_from, default_from_name, allowed_from_names,
		          rate_limit_rps, rate_limit_burst,
		          expires_at, revoked_at, last_used_at, created_at, updated_at
	`
	var scopes []string
	if len(in.Scopes) > 0 {
		scopes = in.Scopes
	}
	var allowed []string
	if len(in.AllowedFromNames) > 0 {
		allowed = in.AllowedFromNames
	}
	k, err := scanAPIKey(s.pool.QueryRow(ctx, q,
		id, strings.TrimSpace(in.Name), scopes,
		strings.TrimSpace(in.DefaultFrom), strings.TrimSpace(in.DefaultFromName), allowed,
		in.RateLimitRPS, in.RateLimitBurst,
		in.ExpiresAt, time.Now().UTC(),
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return apikey.ServiceKey{}, apikey.ErrKeyNotFound
	}
	return k, err
}

func (s *APIKeyStore) Revoke(ctx context.Context, id string, at time.Time) (apikey.ServiceKey, error) {
	const q = `
		UPDATE service_api_keys
		SET revoked_at = $2,
		    updated_at = $2
		WHERE id = $1
		RETURNING id, app_id, name, key_prefix, key_hash, scopes,
		          default_from, default_from_name, allowed_from_names,
		          rate_limit_rps, rate_limit_burst,
		          expires_at, revoked_at, last_used_at, created_at, updated_at
	`
	k, err := scanAPIKey(s.pool.QueryRow(ctx, q, id, at))
	if errors.Is(err, pgx.ErrNoRows) {
		return apikey.ServiceKey{}, apikey.ErrKeyNotFound
	}
	return k, err
}

func (s *APIKeyStore) TouchLastUsed(ctx context.Context, id string, at time.Time) error {
	_, err := s.pool.Exec(ctx, `UPDATE service_api_keys SET last_used_at = $2 WHERE id = $1`, id, at)
	return err
}

func scanAPIKey(row pgx.Row) (apikey.ServiceKey, error) {
	var k apikey.ServiceKey
	err := row.Scan(
		&k.ID, &k.AppID, &k.Name, &k.KeyPrefix, &k.KeyHash, &k.Scopes,
		&k.DefaultFrom, &k.DefaultFromName, &k.AllowedFromNames,
		&k.RateLimitRPS, &k.RateLimitBurst,
		&k.ExpiresAt, &k.RevokedAt, &k.LastUsedAt, &k.CreatedAt, &k.UpdatedAt,
	)
	return k, err
}
