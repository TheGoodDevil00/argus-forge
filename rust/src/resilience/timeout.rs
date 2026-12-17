use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use crate::core::clock::{Clock, default_clock};
use crate::core::context::{OperationContext, get_current_context, use_context};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};

/// Executes `fn_op` bounded by `timeout_seconds` and any enclosing [`OperationContext`] deadline
/// or cancellation signal, shrinking (never extending) outer deadlines.
pub async fn run_with_timeout<F, Fut, T>(
    timeout_seconds: Option<f64>,
    context: Option<OperationContext>,
    clock: Option<Arc<dyn Clock>>,
    metrics: Option<Arc<dyn Metrics>>,
    fn_op: F,
) -> ArgusResult<T>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ArgusResult<T>>,
{
    if let Some(t) = timeout_seconds
        && (!t.is_finite() || t < 0.0)
    {
        return Err(
            ArgusError::configuration("timeout_seconds should be a finite number >= 0")
                .with_detail("timeout_seconds", json!(t)),
        );
    }

    let clk = clock.unwrap_or_else(default_clock);
    let met = metrics.unwrap_or_else(noop_metrics);

    let base_ctx = context.or_else(get_current_context);
    let scoped_ctx = match (base_ctx, timeout_seconds) {
        (None, t) => OperationContext::create(None, t, &*clk)?,
        (Some(ctx), Some(t)) => ctx.with_timeout(t, &*clk)?,
        (Some(ctx), None) => ctx,
    };

    scoped_ctx.check_active(&*clk)?;
    let remaining = scoped_ctx.remaining_seconds(&*clk);
    let ctx_for_work = scoped_ctx.clone();
    let work_fut = use_context(ctx_for_work, fn_op());

    match remaining {
        None => {
            tokio::select! {
                biased;
                () = scoped_ctx.wait_canceled() => {
                    met.increment("operation_canceled_total", 1.0, None);
                    Err(ArgusError::canceled("Operation was canceled")
                        .with_detail("correlation_id", json!(scoped_ctx.correlation_id)))
                }
                res = work_fut => res,
            }
        }
        Some(rem) => {
            let timeout_fut = async {
                if clk.supports_virtual_timers() {
                    clk.sleep(rem).await;
                } else if rem <= 0.0 {
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(Duration::from_secs_f64(rem)).await;
                }
            };
            tokio::select! {
                biased;
                () = scoped_ctx.wait_canceled() => {
                    met.increment("operation_canceled_total", 1.0, None);
                    Err(ArgusError::canceled("Operation was canceled")
                        .with_detail("correlation_id", json!(scoped_ctx.correlation_id)))
                }
                () = timeout_fut => {
                    met.increment("operation_timeout_total", 1.0, None);
                    let mut err = ArgusError::timeout("Operation timed out")
                        .with_detail("correlation_id", json!(scoped_ctx.correlation_id));
                    if let Some(t) = timeout_seconds {
                        err = err.with_detail("timeout_seconds", json!(t));
                    }
                    Err(err)
                }
                res = work_fut => res,
            }
        }
    }
}
