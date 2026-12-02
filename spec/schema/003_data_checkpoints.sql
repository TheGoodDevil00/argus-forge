-- Canonical PostgreSQL DDL for Argus Forge resumable pipeline checkpoints.
CREATE TABLE IF NOT EXISTS argus_data_checkpoints (
    job_name    VARCHAR(128) PRIMARY KEY,
    cursor_json TEXT         NOT NULL,
    updated_at  TIMESTAMPTZ  NOT NULL
);
