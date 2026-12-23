CREATE TABLE IF NOT EXISTS templates (
    id TEXT PRIMARY KEY,
    app_id TEXT NOT NULL DEFAULT 'shared',
    channel TEXT NOT NULL,
    name TEXT NOT NULL,
    locale TEXT NOT NULL DEFAULT 'en',
    description TEXT NOT NULL DEFAULT '',
    subject TEXT NOT NULL DEFAULT '',
    body_html TEXT NOT NULL DEFAULT '',
    body_text TEXT NOT NULL DEFAULT '',
    version INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_templates_unique_key
    ON templates (app_id, channel, name, locale);

CREATE INDEX IF NOT EXISTS idx_templates_app_channel
    ON templates (app_id, channel, name);
