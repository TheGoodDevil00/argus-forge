# Executes all spec/conformance/*.vectors.json suites against the Python implementation.
from __future__ import annotations

import pytest

from argus_forge.testing.conformance import (
    verify_circuit_breaker_vectors,
    verify_error_vectors,
    verify_idempotency_vectors,
    verify_keyset_pagination_vectors,
    verify_rate_limiter_vectors,
    verify_retry_backoff_vectors,
    verify_smtp_classify_vectors,
)

pytestmark = pytest.mark.conformance


def test_retry_backoff_conformance() -> None:
    verify_retry_backoff_vectors()


async def test_circuit_breaker_conformance() -> None:
    await verify_circuit_breaker_vectors()


async def test_rate_limiter_conformance() -> None:
    await verify_rate_limiter_vectors()


def test_keyset_pagination_conformance() -> None:
    verify_keyset_pagination_vectors()


def test_smtp_classify_conformance() -> None:
    verify_smtp_classify_vectors()


def test_idempotency_conformance() -> None:
    verify_idempotency_vectors()


def test_errors_conformance() -> None:
    verify_error_vectors()
