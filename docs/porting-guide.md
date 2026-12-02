# Porting Guide (`spec/` -> New Language)

Components with pure deterministic logic are specified in `spec/components/` and verified by `spec/conformance/*.vectors.json`.

## Steps to Port a Pure Component (e.g., Go / Rust / TypeScript)

1. Read the component specification under `spec/components/<component>.md`.
2. Implement the interface in the target language using an injectable monotonic clock and deterministic PRNG where jitter applies.
3. Write a conformance harness (analogous to `python/src/argus_forge/testing/conformance.py`) that loads `spec/conformance/<component>.vectors.json` and asserts every vector passes.
4. For stateful/I/O packages (`db/`, `mail/`), port integration tests against the shared `deploy/docker-compose.yml` Postgres + Mailpit stack rather than JSON vectors.
