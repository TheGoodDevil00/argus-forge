-- Canonical PostgreSQL DDL for Argus Forge email suppression storage.
CREATE TABLE IF NOT EXISTS argus_mail_suppressions (
    email      VARCHAR(320) PRIMARY KEY,
    reason     VARCHAR(32)  NOT NULL,
    detail     TEXT,
    created_at TIMESTAMPTZ  NOT NULL
);
