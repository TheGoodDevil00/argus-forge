## Summary

<!-- What changed and why? Reference related issues or ADRs if applicable. -->

## Verification

- [ ] Python (`make lint format-check typecheck arch test stress`)
- [ ] Go (`make go-test`)
- [ ] Rust (`make rust-test`)
- [ ] Edge Console (`make web-check`)
- [ ] Live Postgres / PgBouncer / Mailpit integration tests (if touching `db/`, `mail/`, or `spec/schema/`)

## Spec & Cross-Language Parity

- [ ] Updated `spec/components/` and/or `spec/conformance/` (if changing behavior)
- [ ] Verified no hardcoded credentials, personal cloud IDs, or local paths were introduced
