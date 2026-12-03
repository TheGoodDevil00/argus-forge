use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::core::clock::{Clock, default_clock};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IdempotencyStatus {
    InProgress,
    Completed,
}

impl IdempotencyStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InProgress => "IN_PROGRESS",
            Self::Completed => "COMPLETED",
        }
    }
}

#[derive(Debug, Clone)]
pub struct IdempotencyRecord {
    pub key: String,
    pub request_hash: String,
    pub status: IdempotencyStatus,
    pub response_payload: Option<Value>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct AcquireOutcome {
    pub acquired: bool,
    pub record: Option<IdempotencyRecord>,
}

#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    async fn try_acquire(
        &self,
        key: &str,
        request_hash: &str,
        ttl_seconds: f64,
    ) -> ArgusResult<AcquireOutcome>;

    async fn complete(
        &self,
        key: &str,
        request_hash: &str,
        response_payload: Value,
    ) -> ArgusResult<()>;

    async fn release(&self, key: &str, request_hash: &str) -> ArgusResult<()>;
}

fn write_canonical_json(value: &Value, buf: &mut Vec<u8>) -> ArgusResult<()> {
    match value {
        Value::Null => buf.extend_from_slice(b"null"),
        Value::Bool(b) => buf.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Number(n) => {
            // serde_json::Number is guaranteed finite unless arbitrary_precision holds invalid tokens.
            let s = n.to_string();
            if s == "NaN" || s.contains("inf") || s.contains("Inf") {
                return Err(ArgusError::configuration(
                    "Idempotency request_payload must be canonical JSON serializable",
                ));
            }
            buf.extend_from_slice(s.as_bytes());
        }
        Value::String(s) => serde_json::to_writer(&mut *buf, s).map_err(|_| {
            ArgusError::configuration(
                "Idempotency request_payload must be canonical JSON serializable",
            )
        })?,
        Value::Array(items) => {
            buf.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    buf.push(b',');
                }
                write_canonical_json(item, buf)?;
            }
            buf.push(b']');
        }
        Value::Object(map) => {
            let mut prev: Option<&str> = None;
            let mut sorted = true;
            for k in map.keys() {
                if let Some(p) = prev
                    && p > k.as_str()
                {
                    sorted = false;
                    break;
                }
                prev = Some(k.as_str());
            }
            buf.push(b'{');
            if sorted {
                for (idx, (k, v)) in map.iter().enumerate() {
                    if idx > 0 {
                        buf.push(b',');
                    }
                    serde_json::to_writer(&mut *buf, k).map_err(|_| {
                        ArgusError::configuration(
                            "Idempotency request_payload must be canonical JSON serializable",
                        )
                    })?;
                    buf.push(b':');
                    write_canonical_json(v, buf)?;
                }
            } else {
                let mut entries: Vec<(&String, &Value)> = map.iter().collect();
                entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
                for (idx, (k, v)) in entries.into_iter().enumerate() {
                    if idx > 0 {
                        buf.push(b',');
                    }
                    serde_json::to_writer(&mut *buf, k).map_err(|_| {
                        ArgusError::configuration(
                            "Idempotency request_payload must be canonical JSON serializable",
                        )
                    })?;
                    buf.push(b':');
                    write_canonical_json(v, buf)?;
                }
            }
            buf.push(b'}');
        }
    }
    Ok(())
}

/// Encodes a JSON value into compact, recursively key-sorted UTF-8 bytes without HTML escaping.
pub fn canonical_json_bytes(value: &Value) -> ArgusResult<Vec<u8>> {
    let mut buf = Vec::with_capacity(128);
    write_canonical_json(value, &mut buf)?;
    Ok(buf)
}

/// Computes the canonical lowercase 64-char hex SHA-256 hash matching `spec/conformance/idempotency.vectors.json`.
pub fn compute_request_hash(payload: &Value) -> ArgusResult<String> {
    let bytes = canonical_json_bytes(payload)?;
    let digest = Sha256::digest(&bytes);
    Ok(hex::encode(digest))
}

struct InMemoryEntry {
    record: IdempotencyRecord,
    seq: u64,
}

struct InMemoryState {
    records: HashMap<String, InMemoryEntry>,
    order: VecDeque<(String, u64)>,
    seq: u64,
}

/// Thread-safe, LRU-bounded in-memory [`IdempotencyStore`] for unit tests and local execution.
pub struct InMemoryIdempotencyStore {
    max_keys: Option<usize>,
    clock: Arc<dyn Clock>,
    state: Mutex<InMemoryState>,
}

impl InMemoryIdempotencyStore {
    pub fn new(max_keys: Option<usize>, clock: Option<Arc<dyn Clock>>) -> ArgusResult<Self> {
        if let Some(mk) = max_keys
            && mk < 1
        {
            return Err(ArgusError::configuration("max_keys must be >= 1 when set")
                .with_detail("max_keys", json!(mk)));
        }
        Ok(Self {
            max_keys,
            clock: clock.unwrap_or_else(default_clock),
            state: Mutex::new(InMemoryState {
                records: HashMap::new(),
                order: VecDeque::new(),
                seq: 0,
            }),
        })
    }
}

#[async_trait]
impl IdempotencyStore for InMemoryIdempotencyStore {
    async fn try_acquire(
        &self,
        key: &str,
        request_hash: &str,
        ttl_seconds: f64,
    ) -> ArgusResult<AcquireOutcome> {
        if key.is_empty() {
            return Err(ArgusError::configuration(
                "Idempotency key must be non-empty",
            ));
        }
        let now = self.clock.utc_now();
        let mut st = self.state.lock();

        if let Some(entry) = st.records.get(key) {
            if entry.record.expires_at <= now {
                st.records.remove(key);
            } else {
                st.seq = st.seq.wrapping_add(1);
                let seq = st.seq;
                let entry_mut = st.records.get_mut(key).expect("key checked");
                entry_mut.seq = seq;
                let cloned = entry_mut.record.clone();
                st.order.push_back((key.to_owned(), seq));
                return Ok(AcquireOutcome {
                    acquired: false,
                    record: Some(cloned),
                });
            }
        }

        if let Some(limit) = self.max_keys
            && st.records.len() >= limit
        {
            st.records.retain(|_, v| v.record.expires_at > now);
            while st.records.len() >= limit {
                let Some((old_k, old_seq)) = st.order.pop_front() else {
                    break;
                };
                if st.records.get(&old_k).is_some_and(|e| e.seq == old_seq) {
                    st.records.remove(&old_k);
                }
            }
        }

        let ttl_ns = (ttl_seconds * 1_000_000_000.0).round() as i64;
        let expires_at = now + ChronoDuration::nanoseconds(ttl_ns);
        let record = IdempotencyRecord {
            key: key.to_owned(),
            request_hash: request_hash.to_owned(),
            status: IdempotencyStatus::InProgress,
            response_payload: None,
            created_at: now,
            expires_at,
        };
        st.seq = st.seq.wrapping_add(1);
        let seq = st.seq;
        st.records.insert(
            key.to_owned(),
            InMemoryEntry {
                record: record.clone(),
                seq,
            },
        );
        st.order.push_back((key.to_owned(), seq));
        Ok(AcquireOutcome {
            acquired: true,
            record: Some(record),
        })
    }

    async fn complete(
        &self,
        key: &str,
        request_hash: &str,
        response_payload: Value,
    ) -> ArgusResult<()> {
        let mut st = self.state.lock();
        st.seq = st.seq.wrapping_add(1);
        let seq = st.seq;
        let Some(entry) = st.records.get_mut(key) else {
            return Ok(());
        };
        if entry.record.request_hash != request_hash {
            return Ok(());
        }
        entry.record.status = IdempotencyStatus::Completed;
        entry.record.response_payload = Some(response_payload);
        entry.seq = seq;
        st.order.push_back((key.to_owned(), seq));
        Ok(())
    }

    async fn release(&self, key: &str, request_hash: &str) -> ArgusResult<()> {
        let mut st = self.state.lock();
        if let Some(entry) = st.records.get(key)
            && entry.record.request_hash == request_hash
            && entry.record.status == IdempotencyStatus::InProgress
        {
            st.records.remove(key);
        }
        Ok(())
    }
}

/// Two-phase idempotency coordinator: acquires `IN_PROGRESS` lock, executes work outside
/// DB transactions, shields `release()` on error/cancellation, and persists `COMPLETED`.
pub struct IdempotencyExecutor {
    store: Arc<dyn IdempotencyStore>,
    ttl_seconds: f64,
    metrics: Arc<dyn Metrics>,
}

struct ReleaseGuard {
    store: Arc<dyn IdempotencyStore>,
    key: String,
    request_hash: String,
    completed: bool,
}

impl ReleaseGuard {
    fn disarm(&mut self) {
        self.completed = true;
    }
}

impl Drop for ReleaseGuard {
    fn drop(&mut self) {
        if !self.completed {
            let store = self.store.clone();
            let key = std::mem::take(&mut self.key);
            let req_hash = std::mem::take(&mut self.request_hash);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = store.release(&key, &req_hash).await;
                });
            }
        }
    }
}

impl IdempotencyExecutor {
    pub fn new(
        store: Arc<dyn IdempotencyStore>,
        ttl_seconds: Option<f64>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        let ttl = ttl_seconds.unwrap_or(86_400.0);
        if !ttl.is_finite() || ttl <= 0.0 {
            return Err(
                ArgusError::configuration("ttl_seconds must be a finite number > 0")
                    .with_detail("ttl_seconds", json!(ttl)),
            );
        }
        Ok(Self {
            store,
            ttl_seconds: ttl,
            metrics: metrics.unwrap_or_else(noop_metrics),
        })
    }

    pub async fn execute<F, Fut>(
        &self,
        key: &str,
        request_payload: &Value,
        fn_op: F,
    ) -> ArgusResult<Value>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = ArgusResult<Value>>,
    {
        if key.is_empty() {
            return Err(ArgusError::configuration(
                "Idempotency key must be non-empty",
            ));
        }

        let request_hash = compute_request_hash(request_payload)?;
        let outcome = self
            .store
            .try_acquire(key, &request_hash, self.ttl_seconds)
            .await?;

        if !outcome.acquired {
            let record = outcome.record.ok_or_else(|| {
                ArgusError::unknown("Idempotency store returned acquired=false without record")
            })?;
            if record.request_hash != request_hash {
                self.metrics
                    .increment("idempotency_conflict_total", 1.0, None);
                return Err(ArgusError::idempotency_conflict(format!(
                    "Idempotency key {key:?} already used with a different payload"
                ))
                .with_detail("key", json!(key)));
            }
            if record.status == IdempotencyStatus::InProgress {
                return Err(ArgusError::conflict(format!(
                    "Request for idempotency key {key:?} is still in progress"
                ))
                .with_detail("key", json!(key)));
            }
            self.metrics
                .increment("idempotency_replayed_total", 1.0, None);
            return Ok(record.response_payload.unwrap_or(Value::Null));
        }

        let mut release_guard = ReleaseGuard {
            store: self.store.clone(),
            key: key.to_owned(),
            request_hash: request_hash.clone(),
            completed: false,
        };

        let result = match fn_op().await {
            Ok(v) => v,
            Err(err) => {
                release_guard.disarm();
                let _ = self.store.release(key, &request_hash).await;
                return Err(err);
            }
        };

        release_guard.disarm();
        self.store
            .complete(key, &request_hash, result.clone())
            .await?;
        self.metrics
            .increment("idempotency_executed_total", 1.0, None);
        Ok(result)
    }
}
