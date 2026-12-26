ALTER TABLE notifications
  ADD COLUMN IF NOT EXISTS payload_json JSONB;
