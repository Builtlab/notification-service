ALTER TABLE notifications
    ADD COLUMN IF NOT EXISTS delivery_event TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS delivered_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_notifications_provider_message_id
    ON notifications (provider_message_id)
    WHERE provider_message_id <> '';
