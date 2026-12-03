use std::future::Future;
use std::sync::Arc;

use serde_json::json;

use crate::core::clock::{Clock, default_clock};
use crate::core::context::{OperationContext, get_current_context, use_context};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};

use super::backoff::{BackoffStrategy, ExponentialBackoff};

pub type RetryPredicate = Arc<dyn Fn(&ArgusError) -> bool + Send + Sync>;

/// Default retry predicate: retries only when `err.retryable == true` (never retries `PermanentError` or `CANCELED`).
#[must_use]
pub fn default_retry_predicate(err: &ArgusError) -> bool {
    err.retryable
}

async fn sleep_with_context(
    delay: f64,
    clock: &dyn Clock,
    ctx: Option<&OperationContext>,
) -> ArgusResult<()> {
    match ctx {
        None => {
            clock.sleep(delay).await;
            Ok(())
        }
        Some(c) => {
            tokio::select! {
                biased;
                () = c.wait_canceled() => c.check_active(clock),
                () = clock.sleep(delay) => c.check_active(clock),
            }
        }
    }
}

/// Deadline-aware async retry policy with configurable backoff and retry predicate.
#[derive(Clone)]
pub struct RetryPolicy {
    pub max_attempts: usize,
    pub backoff: Arc<dyn BackoffStrategy>,
    pub retry_on: RetryPredicate,
    pub clock: Arc<dyn Clock>,
    pub metrics: Arc<dyn Metrics>,
}

impl RetryPolicy {
    /// Creates a new [`RetryPolicy`], validating `max_attempts >= 1`.
    pub fn new(
        max_attempts: usize,
        backoff: Arc<dyn BackoffStrategy>,
        retry_on: Option<RetryPredicate>,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        if max_attempts < 1 {
            return Err(ArgusError::configuration("max_attempts must be >= 1")
                .with_detail("max_attempts", json!(max_attempts)));
        }
        Ok(Self {
            max_attempts,
            backoff,
            retry_on: retry_on.unwrap_or_else(|| Arc::new(default_retry_predicate)),
            clock: clock.unwrap_or_else(default_clock),
            metrics: metrics.unwrap_or_else(noop_metrics),
        })
    }

    /// Creates a [`RetryPolicy`] with default settings (`3` attempts, exponential backoff).
    #[must_use]
    pub fn with_defaults() -> Self {
        Self {
            max_attempts: 3,
            backoff: Arc::new(ExponentialBackoff::with_defaults()),
            retry_on: Arc::new(default_retry_predicate),
            clock: default_clock(),
            metrics: noop_metrics(),
        }
    }

    /// Executes `fn_op` with retries up to `max_attempts`, honoring active `OperationContext` deadlines.
    pub async fn execute<F, Fut, T>(
        &self,
        context: Option<OperationContext>,
        mut fn_op: F,
    ) -> ArgusResult<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = ArgusResult<T>> + Send,
    {
        let ctx = context.or_else(get_current_context);
        let mut prev_delay: Option<f64> = None;

        for attempt in 1..=self.max_attempts {
            if let Some(c) = &ctx {
                c.check_active(&*self.clock)?;
            }

            let res = match &ctx {
                Some(c) => use_context(c.clone(), fn_op()).await,
                None => fn_op().await,
            };

            match res {
                Ok(val) => return Ok(val),
                Err(err) => {
                    if !(self.retry_on)(&err) {
                        return Err(err);
                    }

                    if attempt >= self.max_attempts {
                        let attempts_str = attempt.to_string();
                        self.metrics.increment(
                            "retry_exhausted_total",
                            1.0,
                            Some(&[("attempts", attempts_str.as_str())]),
                        );
                        return Err(ArgusError::retry_exhausted(
                            format!("Operation failed after {attempt} attempt(s)"),
                            attempt,
                        )
                        .with_detail("last_error", json!(err.to_string()))
                        .with_source(err));
                    }

                    let delay = self.backoff.next_delay(attempt, prev_delay)?;
                    prev_delay = Some(delay);

                    if let Some(c) = &ctx {
                        c.check_active(&*self.clock)?;
                        if let Some(remaining) = c.remaining_seconds(&*self.clock)
                            && delay >= remaining
                        {
                            return Err(ArgusError::timeout(
                                "Remaining deadline too short for next retry backoff",
                            )
                            .with_detail("attempt", json!(attempt))
                            .with_detail("delay_seconds", json!(delay))
                            .with_detail("remaining_seconds", json!(remaining))
                            .with_source(err));
                        }
                    }

                    let attempt_str = attempt.to_string();
                    self.metrics.increment(
                        "retry_attempts_total",
                        1.0,
                        Some(&[("attempt", attempt_str.as_str())]),
                    );
                    sleep_with_context(delay, &*self.clock, ctx.as_ref()).await?;
                }
            }
        }

        unreachable!("retry loop always returns before exiting")
    }
}

/// Convenience helper for one-off retries with default or explicit policy.
pub async fn retry_async<F, Fut, T>(
    policy: Option<&RetryPolicy>,
    context: Option<OperationContext>,
    fn_op: F,
) -> ArgusResult<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ArgusResult<T>> + Send,
{
    match policy {
        Some(p) => p.execute(context, fn_op).await,
        None => RetryPolicy::with_defaults().execute(context, fn_op).await,
    }
}
