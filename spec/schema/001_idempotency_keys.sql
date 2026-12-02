-- Canonical PostgreSQL DDL for Argus Forge idempotency storage.
CREATE TABLE IF NOT EXISTS argus_idempotency_keys (
    key           VARCHAR(255) PRIMARY KEY,
    request_hash  VARCHAR(64)  NOT NULL,
    status        VARCHAR(32)  NOT NULL,
    response_json TEXT,
    created_at    TIMESTAMPTZ  NOT NULL,
    expires_at    TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_argus_idempotency_expires_at
    ON argus_idempotency_keys (expires_at);
