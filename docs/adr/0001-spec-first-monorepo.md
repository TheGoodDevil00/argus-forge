# ADR 0001: Spec-First Monorepo

## Status
Accepted

## Context
Argus Forge aims to provide consistent backend primitives across Python first and other languages (such as Go) later without sharing runtime bindings or FFI layers.

## Decision
Keep pure-logic specifications (`spec/components/*.md`) and language-neutral test vectors (`spec/conformance/*.vectors.json`) in the same repository alongside language implementations (`python/`).

## Consequences
- Pure algorithms (backoff, circuit breaker, token bucket, cursor encoding, SMTP classification) share exact behavior across languages.
- I/O-heavy components (`db/`, `mail/`) are verified via integration tests against real Postgres and Mailpit services in `deploy/`.
