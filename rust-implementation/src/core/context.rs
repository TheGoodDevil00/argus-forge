use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::json;
use tokio::sync::Notify;
use uuid::Uuid;

use super::clock::Clock;
use super::errors::{ArgusError, ArgusResult};

#[derive(Debug)]
struct CancelState {
    canceled: AtomicBool,
    notify: Notify,
}

impl CancelState {
    fn new() -> Self {
        Self {
            canceled: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn cancel(&self) {
        self.canceled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn is_canceled(&self) -> bool {
        self.canceled.load(Ordering::Acquire)
    }

    async fn wait_canceled(&self) {
        loop {
            if self.is_canceled() {
                return;
            }
            let notified = self.notify.notified();
            if self.is_canceled() {
                return;
            }
            notified.await;
        }
    }
}

/// Request-scoped correlation ID, monotonic deadline, and cooperative cancellation handle.
#[derive(Debug, Clone)]
pub struct OperationContext {
    pub correlation_id: String,
    pub deadline_at: Option<f64>,
    cancel_state: Arc<CancelState>,
}

impl OperationContext {
    /// Creates a new [`OperationContext`], generating a UUIDv4 hex correlation ID when omitted.
    pub fn create(
        correlation_id: Option<String>,
        timeout_seconds: Option<f64>,
        clock: &dyn Clock,
    ) -> ArgusResult<Self> {
        if let Some(t) = timeout_seconds
            && (!t.is_finite() || t < 0.0)
        {
            return Err(
                ArgusError::configuration("timeout_seconds must be a finite number >= 0")
                    .with_detail("timeout_seconds", json!(t)),
            );
        }
        let corr = match correlation_id {
            Some(c) if !c.is_empty() => c,
            _ => Uuid::new_v4().simple().to_string(),
        };
        let deadline_at = timeout_seconds.map(|t| clock.monotonic() + t);
        Ok(Self {
            correlation_id: corr,
            deadline_at,
            cancel_state: Arc::new(CancelState::new()),
        })
    }

    /// Returns a child context sharing the same correlation ID and cancel signal,
    /// shrinking (never extending) the deadline to `min(self.deadline_at, now + timeout_seconds)`.
    pub fn with_timeout(&self, timeout_seconds: f64, clock: &dyn Clock) -> ArgusResult<Self> {
        if !timeout_seconds.is_finite() || timeout_seconds < 0.0 {
            return Err(
                ArgusError::configuration("timeout_seconds must be a finite number >= 0")
                    .with_detail("timeout_seconds", json!(timeout_seconds)),
            );
        }
        let candidate = clock.monotonic() + timeout_seconds;
        let new_deadline = match self.deadline_at {
            Some(parent) => Some(parent.min(candidate)),
            None => Some(candidate),
        };
        Ok(Self {
            correlation_id: self.correlation_id.clone(),
            deadline_at: new_deadline,
            cancel_state: self.cancel_state.clone(),
        })
    }

    /// Returns remaining seconds before deadline (clamped at `0.0`), or `None` if unbounded.
    #[must_use]
    pub fn remaining_seconds(&self, clock: &dyn Clock) -> Option<f64> {
        self.deadline_at.map(|d| (d - clock.monotonic()).max(0.0))
    }

    /// Returns `true` when the monotonic deadline has been reached or passed.
    #[must_use]
    pub fn is_expired(&self, clock: &dyn Clock) -> bool {
        self.deadline_at.is_some_and(|d| clock.monotonic() >= d)
    }

    /// Triggers cooperative cancellation for this context and all child contexts sharing its signal.
    pub fn cancel(&self) {
        self.cancel_state.cancel();
    }

    /// Returns `true` if cancellation has been requested.
    #[must_use]
    pub fn is_canceled(&self) -> bool {
        self.cancel_state.is_canceled()
    }

    /// Resolves once cancellation is triggered.
    pub async fn wait_canceled(&self) {
        self.cancel_state.wait_canceled().await;
    }

    /// Checks cancellation first (`CANCELED`), then deadline expiration (`TIMEOUT`).
    pub fn check_active(&self, clock: &dyn Clock) -> ArgusResult<()> {
        if self.is_canceled() {
            return Err(ArgusError::canceled("Operation was canceled")
                .with_detail("correlation_id", json!(self.correlation_id)));
        }
        if self.is_expired(clock) {
            return Err(ArgusError::timeout("Operation timed out")
                .with_detail("correlation_id", json!(self.correlation_id)));
        }
        Ok(())
    }
}

tokio::task_local! {
    static CURRENT_CONTEXT: Option<OperationContext>;
}

/// Returns the active task-local [`OperationContext`], if bound.
#[must_use]
pub fn get_current_context() -> Option<OperationContext> {
    CURRENT_CONTEXT.try_with(Clone::clone).ok().flatten()
}

/// Runs `fut` with `ctx` bound as the active task-local [`OperationContext`].
pub async fn use_context<F>(ctx: OperationContext, fut: F) -> F::Output
where
    F: Future,
{
    CURRENT_CONTEXT.scope(Some(ctx), fut).await
}
