CREATE TABLE IF NOT EXISTS service_api_keys (
    id TEXT PRIMARY KEY,
    app_id TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    key_prefix TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    scopes TEXT[] NOT NULL DEFAULT ARRAY['notifications:send', 'templates:read', 'templates:write'],
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_service_api_keys_app_id
    ON service_api_keys (app_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_service_api_keys_key_hash
    ON service_api_keys (key_hash);
