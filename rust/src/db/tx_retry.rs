use std::error::Error;
use std::sync::Arc;

use crate::core::clock::{Clock, default_clock};
use crate::core::context::{OperationContext, get_current_context, use_context};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};
use crate::resilience::{ExponentialBackoff, RetryPolicy};

use super::engine::DatabaseEngine;
use super::session::{DbSession, DbTx, SessionOptions, TxFuture};

/// SQLSTATEs eligible for automatic full-transaction retry (`40001` serialization failure, `40P01` deadlock).
pub const TRANSIENT_PG_SQLSTATES: &[&str] = &["40001", "40P01"];

/// Walks an [`ArgusError`] source chain to extract a PostgreSQL SQLSTATE code if present.
#[must_use]
pub fn extract_sqlstate(err: &ArgusError) -> Option<String> {
    if let Some(val) = err.details.get("sqlstate").and_then(|v| v.as_str())
        && !val.is_empty()
    {
        return Some(val.to_owned());
    }
    let mut cur: Option<&(dyn Error + 'static)> = err.source();
    while let Some(src) = cur {
        if let Some(pg_err) = src.downcast_ref::<tokio_postgres::Error>()
            && let Some(code) = pg_err.code()
        {
            return Some(code.code().to_owned());
        }
        if let Some(argus) = src.downcast_ref::<ArgusError>()
            && let Some(val) = argus.details.get("sqlstate").and_then(|v| v.as_str())
        {
            return Some(val.to_owned());
        }
        cur = src.source();
    }
    None
}

/// Returns `true` when `err` is retryable or carries a transient Postgres SQLSTATE (`40001` / `40P01`).
#[must_use]
pub fn is_retryable_db_error(err: &ArgusError) -> bool {
    if err.retryable {
        return true;
    }
    if let Some(state) = extract_sqlstate(err) {
        return TRANSIENT_PG_SQLSTATES.contains(&state.as_str());
    }
    false
}

/// Executes a transaction function inside [`RetryPolicy`], opening a fresh transaction on each retry attempt.
pub async fn run_in_tx_with_retry<F, T>(
    engine: &DatabaseEngine,
    options: SessionOptions,
    policy: Option<&RetryPolicy>,
    context: Option<OperationContext>,
    clock: Option<Arc<dyn Clock>>,
    metrics: Option<Arc<dyn Metrics>>,
    mut fn_op: F,
) -> ArgusResult<T>
where
    F: for<'tx, 'conn> FnMut(&'tx mut DbTx<'conn>) -> TxFuture<'tx, T> + Send,
    T: Send,
{
    let clk = clock.unwrap_or_else(default_clock);
    let met = metrics.unwrap_or_else(noop_metrics);

    let owned_policy;
    let active_policy = match policy {
        Some(p) => {
            let mut cloned = p.clone();
            cloned.retry_on = Arc::new(is_retryable_db_error);
            owned_policy = cloned;
            &owned_policy
        }
        None => {
            let backoff = Arc::new(ExponentialBackoff::new(0.02, 1.0, 2.0, true, None)?);
            owned_policy = RetryPolicy::new(
                4,
                backoff,
                Some(Arc::new(is_retryable_db_error)),
                Some(clk),
                Some(met),
            )?;
            &owned_policy
        }
    };

    let ctx = context.or_else(get_current_context);
    let mut prev_delay: Option<f64> = None;

    for attempt in 1..=active_policy.max_attempts {
        if let Some(c) = &ctx {
            c.check_active(&*active_policy.clock)?;
        }

        let attempt_fut = async {
            let mut session = DbSession::acquire(engine).await?;
            let mut db_tx = session.begin(options, true).await?;
            match fn_op(&mut db_tx).await {
                Ok(val) => {
                    db_tx.commit().await?;
                    Ok(val)
                }
                Err(err) => {
                    let _ = db_tx.rollback().await;
                    Err(err)
                }
            }
        };

        let res = match &ctx {
            Some(c) => use_context(c.clone(), attempt_fut).await,
            None => attempt_fut.await,
        };

        match res {
            Ok(val) => return Ok(val),
            Err(err) => {
                if !(active_policy.retry_on)(&err) {
                    return Err(err);
                }
                if attempt >= active_policy.max_attempts {
                    let attempts_str = attempt.to_string();
                    active_policy.metrics.increment(
                        "retry_exhausted_total",
                        1.0,
                        Some(&[("attempts", attempts_str.as_str())]),
                    );
                    return Err(ArgusError::retry_exhausted(
                        format!("Operation failed after {attempt} attempt(s)"),
                        attempt,
                    )
                    .with_detail("last_error", serde_json::json!(err.to_string()))
                    .with_source(err));
                }

                let delay = active_policy.backoff.next_delay(attempt, prev_delay)?;
                prev_delay = Some(delay);

                if let Some(c) = &ctx {
                    c.check_active(&*active_policy.clock)?;
                    if let Some(remaining) = c.remaining_seconds(&*active_policy.clock)
                        && delay >= remaining
                    {
                        return Err(ArgusError::timeout(
                            "Remaining deadline too short for next retry backoff",
                        )
                        .with_detail("attempt", serde_json::json!(attempt))
                        .with_detail("delay_seconds", serde_json::json!(delay))
                        .with_detail("remaining_seconds", serde_json::json!(remaining))
                        .with_source(err));
                    }
                }

                let attempt_str = attempt.to_string();
                active_policy.metrics.increment(
                    "retry_attempts_total",
                    1.0,
                    Some(&[("attempt", attempt_str.as_str())]),
                );
                match &ctx {
                    Some(c) => {
                        tokio::select! {
                            biased;
                            () = c.wait_canceled() => c.check_active(&*active_policy.clock)?,
                            () = active_policy.clock.sleep(delay) => c.check_active(&*active_policy.clock)?,
                        }
                    }
                    None => active_policy.clock.sleep(delay).await,
                }
            }
        }
    }
    unreachable!("tx retry loop always returns")
}
