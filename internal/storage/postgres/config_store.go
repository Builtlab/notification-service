package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/QuDaMyker/notification-service/internal/configstore"
)

// ConfigStore implements configstore.Store backed by PostgreSQL.
type ConfigStore struct {
	pool *pgxpool.Pool
}

func NewConfigStore(pool *pgxpool.Pool) *ConfigStore {
	return &ConfigStore{pool: pool}
}

func (s *ConfigStore) ListCategories(ctx context.Context) ([]configstore.Category, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, code, name, description, created_at, updated_at
		FROM configuration_category
		ORDER BY code ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]configstore.Category, 0)
	for rows.Next() {
		var c configstore.Category
		if err := rows.Scan(&c.ID, &c.Code, &c.Name, &c.Description, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *ConfigStore) UpsertCategory(ctx context.Context, cat configstore.Category) (configstore.Category, error) {
	cat.Code = strings.ToLower(strings.TrimSpace(cat.Code))
	cat.Name = strings.TrimSpace(cat.Name)
	cat.Description = strings.TrimSpace(cat.Description)
	if cat.Code == "" || cat.Name == "" {
		return configstore.Category{}, fmt.Errorf("%w: code and name are required", configstore.ErrInvalidInput)
	}
	if cat.ID == "" {
		cat.ID = configstore.NewID("cat")
	}

	var saved configstore.Category
	err := s.pool.QueryRow(ctx, `
		INSERT INTO configuration_category (id, code, name, description)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (code) DO UPDATE SET
			name = EXCLUDED.name,
			description = EXCLUDED.description,
			updated_at = NOW()
		RETURNING id, code, name, description, created_at, updated_at
	`, cat.ID, cat.Code, cat.Name, cat.Description).Scan(
		&saved.ID, &saved.Code, &saved.Name, &saved.Description, &saved.CreatedAt, &saved.UpdatedAt,
	)
	return saved, err
}

func (s *ConfigStore) ListItems(ctx context.Context, categoryCode string) ([]configstore.Item, error) {
	code := strings.ToLower(strings.TrimSpace(categoryCode))
	var (
		rows pgx.Rows
		err  error
	)
	if code != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT d.id, d.category_id, c.code, d.key, d.label, d.value_json,
			       d.is_secret, d.is_enabled, d.priority, d.created_at, d.updated_at
			FROM configuration_data d
			JOIN configuration_category c ON c.id = d.category_id
			WHERE c.code = $1
			ORDER BY d.priority ASC, d.key ASC
		`, code)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT d.id, d.category_id, c.code, d.key, d.label, d.value_json,
			       d.is_secret, d.is_enabled, d.priority, d.created_at, d.updated_at
			FROM configuration_data d
			JOIN configuration_category c ON c.id = d.category_id
			ORDER BY c.code ASC, d.priority ASC, d.key ASC
		`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]configstore.Item, 0)
	for rows.Next() {
		var (
			it      configstore.Item
			valJSON []byte
		)
		if err := rows.Scan(
			&it.ID, &it.CategoryID, &it.CategoryCode, &it.Key, &it.Label, &valJSON,
			&it.IsSecret, &it.IsEnabled, &it.Priority, &it.CreatedAt, &it.UpdatedAt,
		); err != nil {
			return nil, err
		}
		it.Value = unmarshalMap(valJSON)
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *ConfigStore) GetItem(ctx context.Context, id string) (configstore.Item, bool, error) {
	var (
		it      configstore.Item
		valJSON []byte
	)
	err := s.pool.QueryRow(ctx, `
		SELECT d.id, d.category_id, c.code, d.key, d.label, d.value_json,
		       d.is_secret, d.is_enabled, d.priority, d.created_at, d.updated_at
		FROM configuration_data d
		JOIN configuration_category c ON c.id = d.category_id
		WHERE d.id = $1
	`, id).Scan(
		&it.ID, &it.CategoryID, &it.CategoryCode, &it.Key, &it.Label, &valJSON,
		&it.IsSecret, &it.IsEnabled, &it.Priority, &it.CreatedAt, &it.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return configstore.Item{}, false, nil
		}
		return configstore.Item{}, false, err
	}
	it.Value = unmarshalMap(valJSON)
	return it, true, nil
}

func (s *ConfigStore) UpsertItem(ctx context.Context, in configstore.UpsertItemInput) (configstore.Item, error) {
	code := strings.ToLower(strings.TrimSpace(in.CategoryCode))
	key := strings.ToLower(strings.TrimSpace(in.Key))
	if code == "" || key == "" {
		return configstore.Item{}, fmt.Errorf("%w: category_code and key are required", configstore.ErrInvalidInput)
	}

	var catID string
	if err := s.pool.QueryRow(ctx, `SELECT id FROM configuration_category WHERE code = $1`, code).Scan(&catID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return configstore.Item{}, fmt.Errorf("%w: %s", configstore.ErrCategoryNotFound, code)
		}
		return configstore.Item{}, err
	}

	// Check existing row to preserve secrets if masked/omitted
	var existingValBytes []byte
	var existingEnabled bool
	var existingPriority int
	var existingLabel string
	hasExisting := false
	err := s.pool.QueryRow(ctx, `
		SELECT label, value_json, is_enabled, priority
		FROM configuration_data
		WHERE category_id = $1 AND key = $2
	`, catID, key).Scan(&existingLabel, &existingValBytes, &existingEnabled, &existingPriority)
	if err == nil {
		hasExisting = true
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return configstore.Item{}, err
	}

	mergedVal := in.Value
	if mergedVal == nil {
		mergedVal = map[string]any{}
	}
	if hasExisting {
		mergedVal = configstore.MergeSecrets(unmarshalMap(existingValBytes), mergedVal, in.IsSecret)
	}

	label := strings.TrimSpace(in.Label)
	if label == "" && hasExisting {
		label = existingLabel
	}
	enabled := true
	if hasExisting {
		enabled = existingEnabled
	}
	if in.IsEnabled != nil {
		enabled = *in.IsEnabled
	}
	priority := 100
	if hasExisting {
		priority = existingPriority
	}
	if in.Priority != nil {
		priority = *in.Priority
	}

	valBytes, err := json.Marshal(mergedVal)
	if err != nil {
		return configstore.Item{}, err
	}

	var saved configstore.Item
	var savedVal []byte
	now := time.Now().UTC()
	err = s.pool.QueryRow(ctx, `
		INSERT INTO configuration_data (id, category_id, key, label, value_json, is_secret, is_enabled, priority, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
		ON CONFLICT (category_id, key) DO UPDATE SET
			label = EXCLUDED.label,
			value_json = EXCLUDED.value_json,
			is_secret = EXCLUDED.is_secret,
			is_enabled = EXCLUDED.is_enabled,
			priority = EXCLUDED.priority,
			updated_at = EXCLUDED.updated_at
		RETURNING id, category_id, key, label, value_json, is_secret, is_enabled, priority, created_at, updated_at
	`, configstore.NewID("cfg"), catID, key, label, valBytes, in.IsSecret, enabled, priority, now).Scan(
		&saved.ID, &saved.CategoryID, &saved.Key, &saved.Label, &savedVal,
		&saved.IsSecret, &saved.IsEnabled, &saved.Priority, &saved.CreatedAt, &saved.UpdatedAt,
	)
	if err != nil {
		return configstore.Item{}, err
	}
	saved.CategoryCode = code
	saved.Value = unmarshalMap(savedVal)
	return saved, nil
}

func (s *ConfigStore) UpdateItem(ctx context.Context, id string, in configstore.UpdateItemInput) (configstore.Item, error) {
	existing, ok, err := s.GetItem(ctx, id)
	if err != nil {
		return configstore.Item{}, err
	}
	if !ok {
		return configstore.Item{}, configstore.ErrItemNotFound
	}

	if in.Label != nil {
		existing.Label = strings.TrimSpace(*in.Label)
	}
	if in.IsSecret != nil {
		existing.IsSecret = *in.IsSecret
	}
	if in.Value != nil {
		existing.Value = configstore.MergeSecrets(existing.Value, in.Value, existing.IsSecret)
	}
	if in.IsEnabled != nil {
		existing.IsEnabled = *in.IsEnabled
	}
	if in.Priority != nil {
		existing.Priority = *in.Priority
	}

	valBytes, err := json.Marshal(existing.Value)
	if err != nil {
		return configstore.Item{}, err
	}

	now := time.Now().UTC()
	var savedVal []byte
	err = s.pool.QueryRow(ctx, `
		UPDATE configuration_data
		SET label = $2, value_json = $3, is_secret = $4, is_enabled = $5, priority = $6, updated_at = $7
		WHERE id = $1
		RETURNING value_json, updated_at
	`, id, existing.Label, valBytes, existing.IsSecret, existing.IsEnabled, existing.Priority, now).Scan(
		&savedVal, &existing.UpdatedAt,
	)
	if err != nil {
		return configstore.Item{}, err
	}
	existing.Value = unmarshalMap(savedVal)
	return existing, nil
}

func (s *ConfigStore) DeleteItem(ctx context.Context, id string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM configuration_data WHERE id = $1`, id)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func unmarshalMap(raw []byte) map[string]any {
	out := make(map[string]any)
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &out)
	}
	return out
}
