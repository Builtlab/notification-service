ALTER TABLE service_api_keys
    ADD COLUMN IF NOT EXISTS rate_limit_rps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS rate_limit_burst INT;
