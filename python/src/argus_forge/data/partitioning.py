# Key-range and deterministic hash partitioning helpers for parallel batch processing.
from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
import hashlib
from typing import TypeVar

from argus_forge.core.errors import ConfigurationError

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class KeyRange:
    # Half-open interval [start, end) prevents adjacent workers from double-processing boundary IDs.
    start: int
    end: int

    @property
    def size(self) -> int:
        return self.end - self.start


def partition_int_range(start: int, end: int, num_partitions: int) -> list[KeyRange]:
    if num_partitions < 1:
        raise ConfigurationError("num_partitions must be >= 1", details={"num_partitions": num_partitions})
    if end < start:
        raise ConfigurationError("end must be >= start", details={"start": start, "end": end})

    total = end - start
    if total == 0:
        return []

    actual_parts = min(num_partitions, total)
    base_size, remainder = divmod(total, actual_parts)
    ranges: list[KeyRange] = []
    cursor = start
    for idx in range(actual_parts):
        step = base_size + (1 if idx < remainder else 0)
        ranges.append(KeyRange(start=cursor, end=cursor + step))
        cursor += step
    return ranges


def hash_partition(key: str, num_partitions: int) -> int:
    if num_partitions < 1:
        raise ConfigurationError("num_partitions must be >= 1", details={"num_partitions": num_partitions})
    if not key:
        raise ConfigurationError("Partition key must be non-empty")
    # Uses blake2b rather than Python's hash() because PYTHONHASHSEED randomizes hash() per process.
    digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big", signed=False) % num_partitions


def group_by_partition(
    items: Iterable[T],
    *,
    key_fn: Callable[[T], str],
    num_partitions: int,
) -> dict[int, list[T]]:
    buckets: dict[int, list[T]] = {}
    for item in items:
        pid = hash_partition(key_fn(item), num_partitions)
        buckets.setdefault(pid, []).append(item)
    return buckets


__all__ = [
    "KeyRange",
    "group_by_partition",
    "hash_partition",
    "partition_int_range",
]
