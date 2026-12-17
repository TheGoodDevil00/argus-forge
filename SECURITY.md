# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in Argus Forge, please **do not** open a public GitHub issue.

Instead, report it privately via GitHub's **Security Advisories** tab for this repository (`Security` -> `Report a vulnerability`), or contact the maintainer directly using the email listed in [`python/pyproject.toml`](python/pyproject.toml).

Please include:
- The affected component and language implementation (`python/`, `go/`, `rust/`, `web/`, or `deploy/`).
- Steps to reproduce or a minimal proof of concept.
- Potential impact and any suggested remediation.

We aim to acknowledge reports within 48 hours and coordinate a fix before public disclosure.

## Built-In Security Invariants

Argus Forge enforces several security-sensitive defaults across all implementations:

- **Credential masking:** `SecretStr` masks secrets in `str`, `repr`, and structured JSON logs so database DSNs and SMTP passwords do not leak into tracebacks or telemetry.
- **SMTP header injection protection:** `EmailMessage` rejects `\r` and `\n` characters in addresses, display names, subjects, and custom headers before MIME serialization.
- **Template XSS safety:** HTML email rendering enables strict autoescaping by default (`jinja2` in Python, `html/template` in Go, `minijinja` in Rust).
- **Strict JSON validation:** Idempotency request hashing and response serialization reject `NaN`/`Infinity` and non-JSON types with `ConfigurationError`.
- **TLS verification:** Database (`sslmode`) and SMTP (`use_tls` / `start_tls`) clients verify server certificates against system roots or explicit CA bundles; verification errors surface loudly rather than silently downgrading.
- **No hardcoded deployment secrets:** Infrastructure scripts under `deploy/` expect AWS profiles, VPC/subnet IDs, and Cloudflare purge tokens via CLI flags or environment variables.
