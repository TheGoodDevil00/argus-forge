use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::stream::{FuturesUnordered, StreamExt};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::core::clock::{Clock, default_clock};
use crate::core::context::{OperationContext, get_current_context, use_context};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::lifecycle::{HealthReport, HealthStatus, Lifecycle};
use crate::core::metrics::{Metrics, noop_metrics};
use crate::resilience::{BackoffStrategy, ExponentialBackoff};

use super::engine::DatabaseEngine;
use super::session::{DbSession, DbTx, SessionOptions};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OutboxStatus {
    Pending,
    Processing,
    Sent,
    DeadLetter,
}

impl OutboxStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Processing => "PROCESSING",
            Self::Sent => "SENT",
            Self::DeadLetter => "DEAD_LETTER",
        }
    }
}

#[derive(Debug, Clone)]
pub struct OutboxEvent {
    pub id: i64,
    pub topic: String,
    pub payload: Value,
    pub correlation_id: Option<String>,
    pub attempts: i32,
    pub max_attempts: i32,
    pub claim_version: i32,
}

#[async_trait]
pub trait OutboxHandler: Send + Sync {
    async fn handle(&self, event: OutboxEvent) -> ArgusResult<()>;
}

#[async_trait]
impl<F, Fut> OutboxHandler for F
where
    F: Fn(OutboxEvent) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = ArgusResult<()>> + Send,
{
    async fn handle(&self, event: OutboxEvent) -> ArgusResult<()> {
        (self)(event).await
    }
}

/// Writes outbox event rows inside the caller's active database transaction.
pub struct OutboxWriter {
    clock: Arc<dyn Clock>,
}

impl OutboxWriter {
    #[must_use]
    pub fn new(clock: Option<Arc<dyn Clock>>) -> Self {
        Self {
            clock: clock.unwrap_or_else(default_clock),
        }
    }

    pub async fn enqueue(
        &self,
        tx: &DbTx<'_>,
        topic: &str,
        payload: &Value,
        max_attempts: i32,
        available_at: Option<DateTime<Utc>>,
        correlation_id: Option<&str>,
    ) -> ArgusResult<i64> {
        if topic.is_empty() {
            return Err(ArgusError::configuration("Outbox topic must be non-empty"));
        }
        if max_attempts < 1 {
            return Err(ArgusError::configuration("max_attempts must be >= 1"));
        }

        let corr_id: Option<String> = match correlation_id {
            Some(c) if !c.is_empty() => Some(c.to_owned()),
            _ => get_current_context().map(|c| c.correlation_id),
        };
        let now = self.clock.utc_now();
        let avail = available_at.unwrap_or(now);
        let payload_json = serde_json::to_string(payload).map_err(|e| {
            ArgusError::configuration(format!("Failed to serialize outbox payload: {e}"))
        })?;

        let row = tx
            .query_one_typed(
                "INSERT INTO argus_outbox_events (topic, payload_json, correlation_id, status, attempts, max_attempts, available_at, lease_until, claim_version, last_error, created_at, sent_at) VALUES ($1, $2, $3, 'PENDING', 0, $4, $5, NULL, 0, NULL, $6, NULL) RETURNING id",
                &[
                    (&topic, tokio_postgres::types::Type::VARCHAR),
                    (&payload_json, tokio_postgres::types::Type::TEXT),
                    (&corr_id, tokio_postgres::types::Type::VARCHAR),
                    (&max_attempts, tokio_postgres::types::Type::INT4),
                    (&avail, tokio_postgres::types::Type::TIMESTAMPTZ),
                    (&now, tokio_postgres::types::Type::TIMESTAMPTZ),
                ],
            )
            .await?;
        Ok(row.get(0))
    }
}

const CLAIM_OUTBOX_SQL: &str = r#"
WITH picked AS (
    SELECT id
    FROM argus_outbox_events
    WHERE (status = 'PENDING' AND available_at <= $1)
       OR (status = 'PROCESSING' AND lease_until <= $1)
    ORDER BY available_at ASC, id ASC
    LIMIT $3
    FOR UPDATE SKIP LOCKED
)
UPDATE argus_outbox_events AS e
SET status = 'PROCESSING',
    lease_until = $2,
    claim_version = e.claim_version + 1
FROM picked
WHERE e.id = picked.id
RETURNING e.id, e.topic, e.payload_json, e.correlation_id, e.attempts, e.max_attempts, e.claim_version, e.available_at
"#;

/// Configuration for [`OutboxRelay`].
#[derive(Clone)]
pub struct OutboxRelayConfig {
    pub name: String,
    pub batch_size: i64,
    pub poll_interval_seconds: f64,
    pub max_poll_interval_seconds: Option<f64>,
    pub lease_seconds: f64,
    pub handler_concurrency: usize,
    pub backoff: Option<Arc<dyn BackoffStrategy>>,
    pub clock: Option<Arc<dyn Clock>>,
    pub metrics: Option<Arc<dyn Metrics>>,
}

impl Default for OutboxRelayConfig {
    fn default() -> Self {
        Self {
            name: "outbox_relay".to_owned(),
            batch_size: 50,
            poll_interval_seconds: 0.5,
            max_poll_interval_seconds: None,
            lease_seconds: 30.0,
            handler_concurrency: 10,
            backoff: None,
            clock: None,
            metrics: None,
        }
    }
}

#[derive(Debug, Default)]
struct RelayHealthState {
    consecutive_failures: u64,
    last_error: Option<String>,
}

/// 3-phase transactional outbox relay (`Claim` -> `Dispatch` outside DB tx -> `Finalize` with optimistic CAS).
pub struct OutboxRelay {
    engine: Arc<DatabaseEngine>,
    name: String,
    batch_size: i64,
    poll_interval_seconds: f64,
    max_poll_interval_seconds: f64,
    lease_seconds: f64,
    handler_concurrency: usize,
    backoff: Arc<dyn BackoffStrategy>,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    handlers: Mutex<HashMap<String, Arc<dyn OutboxHandler>>>,
    runtime: AsyncMutex<Option<(CancellationToken, JoinHandle<()>)>>,
    health_state: Arc<Mutex<RelayHealthState>>,
}

impl OutboxRelay {
    pub fn new(engine: Arc<DatabaseEngine>, cfg: OutboxRelayConfig) -> ArgusResult<Self> {
        if cfg.batch_size < 1 {
            return Err(ArgusError::configuration("batch_size must be >= 1"));
        }
        if !cfg.poll_interval_seconds.is_finite() || cfg.poll_interval_seconds <= 0.0 {
            return Err(ArgusError::configuration(
                "poll_interval_seconds must be > 0",
            ));
        }
        let max_poll = cfg
            .max_poll_interval_seconds
            .unwrap_or(cfg.poll_interval_seconds);
        if !max_poll.is_finite() || max_poll < cfg.poll_interval_seconds {
            return Err(ArgusError::configuration(
                "max_poll_interval_seconds must be finite and >= poll_interval_seconds",
            ));
        }
        if !cfg.lease_seconds.is_finite() || cfg.lease_seconds <= 0.0 {
            return Err(ArgusError::configuration("lease_seconds must be > 0"));
        }
        if cfg.handler_concurrency < 1 {
            return Err(ArgusError::configuration(
                "handler_concurrency must be >= 1",
            ));
        }
        let backoff = match cfg.backoff {
            Some(b) => b,
            None => Arc::new(ExponentialBackoff::new(1.0, 300.0, 2.0, true, None)?),
        };
        Ok(Self {
            engine,
            name: if cfg.name.is_empty() {
                "outbox_relay".to_owned()
            } else {
                cfg.name
            },
            batch_size: cfg.batch_size,
            poll_interval_seconds: cfg.poll_interval_seconds,
            max_poll_interval_seconds: max_poll,
            lease_seconds: cfg.lease_seconds,
            handler_concurrency: cfg.handler_concurrency,
            backoff,
            clock: cfg.clock.unwrap_or_else(default_clock),
            metrics: cfg.metrics.unwrap_or_else(noop_metrics),
            handlers: Mutex::new(HashMap::new()),
            runtime: AsyncMutex::new(None),
            health_state: Arc::new(Mutex::new(RelayHealthState::default())),
        })
    }

    pub fn register_handler(
        &self,
        topic: impl Into<String>,
        handler: Arc<dyn OutboxHandler>,
    ) -> ArgusResult<()> {
        let t = topic.into();
        if t.is_empty() {
            return Err(ArgusError::configuration("Outbox topic must be non-empty"));
        }
        self.handlers.lock().insert(t, handler);
        Ok(())
    }

    async fn claim_batch(&self) -> ArgusResult<Vec<OutboxEvent>> {
        let now = self.clock.utc_now();
        let lease_ns = (self.lease_seconds * 1_000_000_000.0).round() as i64;
        let lease_until = now + ChronoDuration::nanoseconds(lease_ns);
        let batch_size = self.batch_size;

        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        let rows = match db_tx
            .query_typed(
                CLAIM_OUTBOX_SQL,
                &[
                    (&now, tokio_postgres::types::Type::TIMESTAMPTZ),
                    (&lease_until, tokio_postgres::types::Type::TIMESTAMPTZ),
                    (&batch_size, tokio_postgres::types::Type::INT8),
                ],
            )
            .await
        {
            Ok(r) => r,
            Err(err) => {
                let _ = db_tx.rollback().await;
                return Err(err);
            }
        };
        db_tx.commit().await?;

        let mut claimed: Vec<(DateTime<Utc>, OutboxEvent)> = Vec::with_capacity(rows.len());
        for row in rows {
            let raw_json: String = row.get(2);
            let payload: Value = serde_json::from_str(&raw_json).unwrap_or(Value::Null);
            let avail: DateTime<Utc> = row.get(7);
            claimed.push((
                avail,
                OutboxEvent {
                    id: row.get(0),
                    topic: row.get(1),
                    payload,
                    correlation_id: row.get(3),
                    attempts: row.get(4),
                    max_attempts: row.get(5),
                    claim_version: row.get(6),
                },
            ));
        }
        claimed.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.id.cmp(&b.1.id)));
        Ok(claimed.into_iter().map(|(_, ev)| ev).collect())
    }

    async fn dispatch_one(
        &self,
        event: OutboxEvent,
        sem: Arc<Semaphore>,
    ) -> (OutboxEvent, Option<String>) {
        let _permit = match sem.acquire_owned().await {
            Ok(p) => p,
            Err(_) => {
                return (event, Some("Relay semaphore closed".to_owned()));
            }
        };
        let handler = self.handlers.lock().get(&event.topic).cloned();
        let err_msg = match handler {
            None => Some(format!("No handler registered for topic {:?}", event.topic)),
            Some(h) => {
                let ctx =
                    OperationContext::create(event.correlation_id.clone(), None, &*self.clock).ok();
                let res = match ctx {
                    Some(c) => use_context(c, h.handle(event.clone())).await,
                    None => h.handle(event.clone()).await,
                };
                res.err().map(|e| e.to_string())
            }
        };
        (event, err_msg)
    }

    async fn finalize_batch(
        &self,
        mut outcomes: Vec<(OutboxEvent, Option<String>)>,
    ) -> ArgusResult<()> {
        if outcomes.is_empty() {
            return Ok(());
        }
        outcomes.sort_by_key(|(ev, _)| ev.id);
        let now = self.clock.utc_now();

        let mut sent = Vec::new();
        let mut failed = Vec::new();
        for (ev, err) in outcomes {
            if let Some(e) = err {
                failed.push((ev, e));
            } else {
                sent.push(ev);
            }
        }

        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        let res: ArgusResult<()> = async {
            if sent.len() == 1 {
                let ev = &sent[0];
                let affected = db_tx
                    .execute_counting_typed(
                        "UPDATE argus_outbox_events SET status = 'SENT', lease_until = NULL, sent_at = $1, last_error = NULL WHERE id = $2 AND status = 'PROCESSING' AND claim_version = $3",
                        &[
                            (&now as &(dyn tokio_postgres::types::ToSql + Sync), tokio_postgres::types::Type::TIMESTAMPTZ),
                            (&ev.id, tokio_postgres::types::Type::INT8),
                            (&ev.claim_version, tokio_postgres::types::Type::INT4),
                        ],
                    )
                    .await?;
                if affected > 0 {
                    self.metrics.increment(
                        "outbox_sent_total",
                        1.0,
                        Some(&[("topic", ev.topic.as_str())]),
                    );
                }
            } else if sent.len() > 1 {
                let ids: Vec<i64> = sent.iter().map(|e| e.id).collect();
                let versions: Vec<i32> = sent.iter().map(|e| e.claim_version).collect();
                let updated = db_tx
                    .query_typed(
                        "UPDATE argus_outbox_events AS e SET status = 'SENT', lease_until = NULL, sent_at = $1, last_error = NULL FROM UNNEST($2::bigint[], $3::int4[]) AS v(id, ver) WHERE e.id = v.id AND e.status = 'PROCESSING' AND e.claim_version = v.ver RETURNING e.topic",
                        &[
                            (&now as &(dyn tokio_postgres::types::ToSql + Sync), tokio_postgres::types::Type::TIMESTAMPTZ),
                            (&ids, tokio_postgres::types::Type::INT8_ARRAY),
                            (&versions, tokio_postgres::types::Type::INT4_ARRAY),
                        ],
                    )
                    .await?;
                for row in updated {
                    let topic: String = row.get(0);
                    self.metrics.increment(
                        "outbox_sent_total",
                        1.0,
                        Some(&[("topic", topic.as_str())]),
                    );
                }
            }

            let mut dead_letters: Vec<(&OutboxEvent, i32, &str)> = Vec::new();
            let mut retries: Vec<(&OutboxEvent, i32, DateTime<Utc>, &str)> = Vec::new();
            for (ev, err_msg) in &failed {
                let next_attempt = ev.attempts + 1;
                if next_attempt >= ev.max_attempts {
                    dead_letters.push((ev, next_attempt, err_msg.as_str()));
                } else {
                    let delay = self
                        .backoff
                        .next_delay(next_attempt as usize, None)
                        .unwrap_or(1.0);
                    let delay_ns = (delay * 1_000_000_000.0).round() as i64;
                    let avail = now + ChronoDuration::nanoseconds(delay_ns);
                    retries.push((ev, next_attempt, avail, err_msg.as_str()));
                }
            }

            if dead_letters.len() == 1 {
                let (ev, next_attempt, err_msg) = dead_letters[0];
                let affected = db_tx
                    .execute_counting_typed(
                        "UPDATE argus_outbox_events SET status = 'DEAD_LETTER', lease_until = NULL, attempts = $1, last_error = $2 WHERE id = $3 AND status = 'PROCESSING' AND claim_version = $4",
                        &[
                            (&next_attempt as &(dyn tokio_postgres::types::ToSql + Sync), tokio_postgres::types::Type::INT4),
                            (&err_msg, tokio_postgres::types::Type::TEXT),
                            (&ev.id, tokio_postgres::types::Type::INT8),
                            (&ev.claim_version, tokio_postgres::types::Type::INT4),
                        ],
                    )
                    .await?;
                if affected > 0 {
                    self.metrics.increment(
                        "outbox_dead_letter_total",
                        1.0,
                        Some(&[("topic", ev.topic.as_str())]),
                    );
                }
            } else if dead_letters.len() > 1 {
                let ids: Vec<i64> = dead_letters.iter().map(|(e, _, _)| e.id).collect();
                let vers: Vec<i32> = dead_letters.iter().map(|(e, _, _)| e.claim_version).collect();
                let attempts: Vec<i32> = dead_letters.iter().map(|(_, a, _)| *a).collect();
                let errors: Vec<&str> = dead_letters.iter().map(|(_, _, msg)| *msg).collect();
                let updated = db_tx
                    .query_typed(
                        "UPDATE argus_outbox_events AS e SET status = 'DEAD_LETTER', lease_until = NULL, attempts = v.attempts, last_error = v.last_error FROM UNNEST($1::bigint[], $2::int4[], $3::int4[], $4::text[]) AS v(id, ver, attempts, last_error) WHERE e.id = v.id AND e.status = 'PROCESSING' AND e.claim_version = v.ver RETURNING e.topic",
                        &[
                            (&ids as &(dyn tokio_postgres::types::ToSql + Sync), tokio_postgres::types::Type::INT8_ARRAY),
                            (&vers, tokio_postgres::types::Type::INT4_ARRAY),
                            (&attempts, tokio_postgres::types::Type::INT4_ARRAY),
                            (&errors, tokio_postgres::types::Type::TEXT_ARRAY),
                        ],
                    )
                    .await?;
                for row in updated {
                    let topic: String = row.get(0);
                    self.metrics.increment(
                        "outbox_dead_letter_total",
                        1.0,
                        Some(&[("topic", topic.as_str())]),
                    );
                }
            }

            if retries.len() == 1 {
                let (ev, next_attempt, avail, err_msg) = retries[0];
                let affected = db_tx
                    .execute_counting_typed(
                        "UPDATE argus_outbox_events SET status = 'PENDING', lease_until = NULL, attempts = $1, available_at = $2, last_error = $3 WHERE id = $4 AND status = 'PROCESSING' AND claim_version = $5",
                        &[
                            (&next_attempt as &(dyn tokio_postgres::types::ToSql + Sync), tokio_postgres::types::Type::INT4),
                            (&avail, tokio_postgres::types::Type::TIMESTAMPTZ),
                            (&err_msg, tokio_postgres::types::Type::TEXT),
                            (&ev.id, tokio_postgres::types::Type::INT8),
                            (&ev.claim_version, tokio_postgres::types::Type::INT4),
                        ],
                    )
                    .await?;
                if affected > 0 {
                    self.metrics.increment(
                        "outbox_retried_total",
                        1.0,
                        Some(&[("topic", ev.topic.as_str())]),
                    );
                }
            } else if retries.len() > 1 {
                let ids: Vec<i64> = retries.iter().map(|(e, _, _, _)| e.id).collect();
                let vers: Vec<i32> = retries.iter().map(|(e, _, _, _)| e.claim_version).collect();
                let attempts: Vec<i32> = retries.iter().map(|(_, a, _, _)| *a).collect();
                let avails: Vec<DateTime<Utc>> = retries.iter().map(|(_, _, av, _)| *av).collect();
                let errors: Vec<&str> = retries.iter().map(|(_, _, _, msg)| *msg).collect();
                let updated = db_tx
                    .query_typed(
                        "UPDATE argus_outbox_events AS e SET status = 'PENDING', lease_until = NULL, attempts = v.attempts, available_at = v.avail_at, last_error = v.last_error FROM UNNEST($1::bigint[], $2::int4[], $3::int4[], $4::timestamptz[], $5::text[]) AS v(id, ver, attempts, avail_at, last_error) WHERE e.id = v.id AND e.status = 'PROCESSING' AND e.claim_version = v.ver RETURNING e.topic",
                        &[
                            (&ids as &(dyn tokio_postgres::types::ToSql + Sync), tokio_postgres::types::Type::INT8_ARRAY),
                            (&vers, tokio_postgres::types::Type::INT4_ARRAY),
                            (&attempts, tokio_postgres::types::Type::INT4_ARRAY),
                            (&avails, tokio_postgres::types::Type::TIMESTAMPTZ_ARRAY),
                            (&errors, tokio_postgres::types::Type::TEXT_ARRAY),
                        ],
                    )
                    .await?;
                for row in updated {
                    let topic: String = row.get(0);
                    self.metrics.increment(
                        "outbox_retried_total",
                        1.0,
                        Some(&[("topic", topic.as_str())]),
                    );
                }
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => db_tx.commit().await,
            Err(err) => {
                let _ = db_tx.rollback().await;
                Err(err)
            }
        }
    }

    /// Runs a single claim -> dispatch -> finalize cycle, returning the number of claimed rows.
    pub async fn process_once(&self) -> ArgusResult<usize> {
        let claimed = self.claim_batch().await?;
        let count = claimed.len();
        if count == 0 {
            return Ok(0);
        }

        let sem = Arc::new(Semaphore::new(self.handler_concurrency));
        let mut futs = FuturesUnordered::new();
        for ev in claimed {
            let sem_c = sem.clone();
            futs.push(self.dispatch_one(ev, sem_c));
        }

        let mut ready = Vec::with_capacity(count);
        while let Some(outcome) = futs.next().await {
            ready.push(outcome);
            // Flush ready batch in chunks or all when drained; flushing immediately on completion
            // when stream yields in bursts keeps lease completion fast.
            if ready.len() >= 10 {
                let batch = std::mem::take(&mut ready);
                self.finalize_batch(batch).await?;
            }
        }
        if !ready.is_empty() {
            self.finalize_batch(ready).await?;
        }

        Ok(count)
    }

    /// Deletes up to `batch_size` `SENT` outbox rows older than `older_than_seconds`.
    pub async fn cleanup_sent(
        &self,
        older_than_seconds: f64,
        batch_size: i64,
    ) -> ArgusResult<u64> {
        if !older_than_seconds.is_finite() || older_than_seconds < 0.0 {
            return Err(
                ArgusError::configuration("older_than_seconds must be a finite number >= 0")
                    .with_detail("older_than_seconds", json!(older_than_seconds)),
            );
        }
        if batch_size < 1 {
            return Err(ArgusError::configuration("batch_size must be >= 1")
                .with_detail("batch_size", json!(batch_size)));
        }
        let cutoff_ns = (older_than_seconds * 1_000_000_000.0).round() as i64;
        let cutoff = self.clock.utc_now() - ChronoDuration::nanoseconds(cutoff_ns);
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        let res = db_tx
            .execute_counting_typed(
                "DELETE FROM argus_outbox_events WHERE id IN (SELECT id FROM argus_outbox_events WHERE status = 'SENT' AND sent_at <= $1 LIMIT $2)",
                &[
                    (&cutoff as &(dyn tokio_postgres::types::ToSql + Sync), tokio_postgres::types::Type::TIMESTAMPTZ),
                    (&batch_size, tokio_postgres::types::Type::INT8),
                ],
            )
            .await;
        match res {
            Ok(cnt) => {
                db_tx.commit().await?;
                Ok(cnt)
            }
            Err(err) => {
                let _ = db_tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn run_poll_loop(
        worker: Arc<Self>,
        token: CancellationToken,
    ) {
        let mut current_interval = worker.poll_interval_seconds;
        while !token.is_cancelled() {
            let count = match worker.process_once().await {
                Ok(n) => {
                    let mut st = worker.health_state.lock();
                    st.consecutive_failures = 0;
                    st.last_error = None;
                    n
                }
                Err(err) => {
                    {
                        let mut st = worker.health_state.lock();
                        st.consecutive_failures += 1;
                        st.last_error = Some(err.to_string());
                    }
                    worker
                        .metrics
                        .increment("outbox_relay_poll_errors_total", 1.0, None);
                    0
                }
            };
            if count > 0 {
                current_interval = worker.poll_interval_seconds;
                if count as i64 >= worker.batch_size {
                    tokio::task::yield_now().await;
                    continue;
                }
            }
            tokio::select! {
                biased;
                () = token.cancelled() => break,
                () = tokio::time::sleep(Duration::from_secs_f64(current_interval)) => {}
            }
            if count == 0 {
                current_interval = (current_interval * 2.0).min(worker.max_poll_interval_seconds);
            }
        }
    }

    pub async fn start_relay(self: &Arc<Self>) -> ArgusResult<()> {
        let mut guard = self.runtime.lock().await;
        if let Some((_, handle)) = guard.as_ref()
            && !handle.is_finished()
        {
            return Ok(());
        }
        {
            let mut st = self.health_state.lock();
            st.consecutive_failures = 0;
            st.last_error = None;
        }
        let token = CancellationToken::new();
        let token_clone = token.clone();
        let relay_clone = Arc::clone(self);
        let handle = tokio::spawn(Self::run_poll_loop(relay_clone, token_clone));
        *guard = Some((token, handle));
        Ok(())
    }

    pub async fn stop_relay(&self) -> ArgusResult<()> {
        let taken = self.runtime.lock().await.take();
        if let Some((token, handle)) = taken {
            token.cancel();
            let _ = handle.await;
        }
        Ok(())
    }
}

#[async_trait]
impl Lifecycle for OutboxRelay {
    fn name(&self) -> &str {
        &self.name
    }

    async fn start(&self) -> ArgusResult<()> {
        let mut guard = self.runtime.lock().await;
        if let Some((_, handle)) = guard.as_ref()
            && !handle.is_finished()
        {
            return Ok(());
        }
        {
            let mut st = self.health_state.lock();
            st.consecutive_failures = 0;
            st.last_error = None;
        }
        let token = CancellationToken::new();
        let token_clone = token.clone();
        let worker_relay = Arc::new(OutboxRelay {
            engine: self.engine.clone(),
            name: self.name.clone(),
            batch_size: self.batch_size,
            poll_interval_seconds: self.poll_interval_seconds,
            max_poll_interval_seconds: self.max_poll_interval_seconds,
            lease_seconds: self.lease_seconds,
            handler_concurrency: self.handler_concurrency,
            backoff: self.backoff.clone(),
            clock: self.clock.clone(),
            metrics: self.metrics.clone(),
            handlers: Mutex::new(self.handlers.lock().clone()),
            runtime: AsyncMutex::new(None),
            health_state: Arc::clone(&self.health_state),
        });
        let handle = tokio::spawn(Self::run_poll_loop(worker_relay, token_clone));
        *guard = Some((token, handle));
        Ok(())
    }

    async fn stop(&self) -> ArgusResult<()> {
        self.stop_relay().await
    }

    async fn health_check(&self) -> HealthReport {
        let running = self
            .runtime
            .lock()
            .await
            .as_ref()
            .is_some_and(|(_, h)| !h.is_finished());
        let (consecutive_failures, last_error) = {
            let st = self.health_state.lock();
            (st.consecutive_failures, st.last_error.clone())
        };
        let mut topics: Vec<String> = self.handlers.lock().keys().cloned().collect();
        topics.sort();
        let mut details = BTreeMap::new();
        details.insert("running".to_owned(), json!(running));
        details.insert("topics".to_owned(), json!(topics));
        details.insert("consecutive_failures".to_owned(), json!(consecutive_failures));
        if let Some(ref err) = last_error {
            details.insert("last_error".to_owned(), json!(err));
        }
        let status = if !running || consecutive_failures >= 3 {
            HealthStatus::Unhealthy
        } else if consecutive_failures > 0 {
            HealthStatus::Degraded
        } else {
            HealthStatus::Healthy
        };
        HealthReport::new(&self.name, status).with_details(details)
    }
}
