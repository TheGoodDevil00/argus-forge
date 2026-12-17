# Deterministic canonical JSON hashing for cross-language idempotency parity.
from __future__ import annotations

import hashlib
import json
from typing import Any

from argus_forge.core.errors import ConfigurationError


def compute_request_hash(payload: Any) -> str:
    """Compute a deterministic SHA-256 hex digest over canonical JSON.

    Keys are sorted recursively with compact separators, unescaped UTF-8, and
    strict JSON primitives (NaN/Infinity rejected) so hashes match Go and Rust
    implementations byte-for-byte.
    """
    try:
        canonical = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ConfigurationError("Idempotency request_payload must be canonical JSON serializable") from exc
    return hashlib.sha256(canonical).hexdigest()


__all__ = ["compute_request_hash"]
