use std::collections::BTreeMap;

use blake2::digest::consts::U8;
use blake2::{Blake2b, Digest};
use serde_json::json;

use crate::core::errors::{ArgusError, ArgusResult};

type Blake2b64 = Blake2b<U8>;

/// Half-open integer interval `[start, end)` for parallel key-range partitioning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyRange {
    pub start: i64,
    pub end: i64,
}

impl KeyRange {
    #[must_use]
    pub const fn size(self) -> i64 {
        self.end - self.start
    }
}

/// Splits `[start, end)` into up to `num_partitions` balanced half-open [`KeyRange`]s.
pub fn partition_int_range(
    start: i64,
    end: i64,
    num_partitions: usize,
) -> ArgusResult<Vec<KeyRange>> {
    if num_partitions < 1 {
        return Err(ArgusError::configuration("num_partitions must be >= 1")
            .with_detail("num_partitions", json!(num_partitions)));
    }
    if end < start {
        return Err(ArgusError::configuration("end must be >= start")
            .with_detail("start", json!(start))
            .with_detail("end", json!(end)));
    }
    let total = (end - start) as usize;
    if total == 0 {
        return Ok(Vec::new());
    }
    let actual_parts = num_partitions.min(total);
    let base_size = total / actual_parts;
    let remainder = total % actual_parts;
    let mut ranges = Vec::with_capacity(actual_parts);
    let mut cursor = start;
    for idx in 0..actual_parts {
        let step = (base_size + usize::from(idx < remainder)) as i64;
        ranges.push(KeyRange {
            start: cursor,
            end: cursor + step,
        });
        cursor += step;
    }
    Ok(ranges)
}

/// Deterministically maps `key` to `[0, num_partitions)` using `BLAKE2b-64`.
pub fn hash_partition(key: &str, num_partitions: usize) -> ArgusResult<usize> {
    if num_partitions < 1 {
        return Err(ArgusError::configuration("num_partitions must be >= 1")
            .with_detail("num_partitions", json!(num_partitions)));
    }
    if key.is_empty() {
        return Err(ArgusError::configuration("Partition key must be non-empty"));
    }
    let digest = Blake2b64::digest(key.as_bytes());
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    let val = u64::from_be_bytes(bytes);
    Ok((val % (num_partitions as u64)) as usize)
}

/// Groups items into deterministic hash-partitioned buckets.
pub fn group_by_partition<T, I, F>(
    items: I,
    key_fn: F,
    num_partitions: usize,
) -> ArgusResult<BTreeMap<usize, Vec<T>>>
where
    I: IntoIterator<Item = T>,
    F: Fn(&T) -> &str,
{
    let mut buckets: BTreeMap<usize, Vec<T>> = BTreeMap::new();
    for item in items {
        let pid = hash_partition(key_fn(&item), num_partitions)?;
        buckets.entry(pid).or_default().push(item);
    }
    Ok(buckets)
}
