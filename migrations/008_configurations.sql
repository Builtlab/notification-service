CREATE TABLE IF NOT EXISTS configuration_category (
    id          TEXT PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS configuration_data (
    id          TEXT PRIMARY KEY,
    category_id TEXT NOT NULL REFERENCES configuration_category(id) ON DELETE CASCADE,
    key         TEXT NOT NULL,
    label       TEXT NOT NULL DEFAULT '',
    value_json  JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_secret   BOOLEAN NOT NULL DEFAULT FALSE,
    is_enabled  BOOLEAN NOT NULL DEFAULT TRUE,
    priority    INTEGER NOT NULL DEFAULT 100,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (category_id, key)
);

CREATE INDEX IF NOT EXISTS idx_configuration_data_category_priority
    ON configuration_data (category_id, priority ASC, key ASC);

INSERT INTO configuration_category (id, code, name, description)
VALUES
    ('cat_email_providers', 'email_providers', 'Email Providers', 'Ordered email delivery providers and credentials for automatic failover.'),
    ('cat_delivery', 'delivery', 'Delivery Settings', 'General delivery and rate limit overrides.')
ON CONFLICT (code) DO NOTHING;
