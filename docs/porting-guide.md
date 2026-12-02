# Porting Guide (`spec/` -> New Language)

Components with deterministic rules are specified in `spec/components/` and verified by `spec/conformance/*.vectors.json`; shared PostgreSQL tables are defined in `spec/schema/*.sql`.

## Steps to Port to a New Language (e.g., Go / Rust / TypeScript)

1. Read the component specification under `spec/components/<component>.md`.
2. Provision stateful tables from `spec/schema/*.sql` (or embed them into your target migration tool such as `goose`/`golang-migrate`/`sqlx`).
3. Implement pure-logic primitives using an injectable monotonic clock and deterministic PRNG where jitter applies.
4. Write a conformance harness (analogous to `python/src/argus_forge/testing/conformance.py`) that loads every `spec/conformance/<component>.vectors.json` and asserts parity.
5. Port stateful integration tests (`db/`, `mail/`) against the shared `deploy/docker-compose.yml` Postgres 16 + PgBouncer + Mailpit stack.
