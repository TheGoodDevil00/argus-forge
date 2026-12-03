use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::core::clock::{Clock, default_clock};
use crate::core::context::{OperationContext, get_current_context};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};

/// RAII permit released back to [`ConcurrencyLimiter`] on drop.
pub struct LimiterPermit {
    _permit: OwnedSemaphorePermit,
    in_flight: Arc<AtomicUsize>,
    metrics: Arc<dyn Metrics>,
    name: Arc<str>,
}

impl Drop for LimiterPermit {
    fn drop(&mut self) {
        let now = self.in_flight.fetch_sub(1, Ordering::AcqRel) - 1;
        self.metrics.gauge(
            "limiter_in_flight",
            now as f64,
            Some(&[("limiter", &*self.name)]),
        );
    }
}

/// Concurrency bulkhead bounding in-flight executions per downstream dependency.
pub struct ConcurrencyLimiter {
    name: Arc<str>,
    max_concurrency: usize,
    wait_timeout_seconds: Option<f64>,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    semaphore: Arc<Semaphore>,
    in_flight: Arc<AtomicUsize>,
}

impl ConcurrencyLimiter {
    pub fn new(
        max_concurrency: usize,
        name: impl Into<String>,
        wait_timeout_seconds: Option<f64>,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        if max_concurrency < 1 {
            return Err(ArgusError::configuration("max_concurrency must be >= 1")
                .with_detail("max_concurrency", json!(max_concurrency)));
        }
        if let Some(t) = wait_timeout_seconds
            && (!t.is_finite() || t < 0.0)
        {
            return Err(ArgusError::configuration(
                "wait_timeout_seconds must be a finite number >= 0",
            )
            .with_detail("wait_timeout_seconds", json!(t)));
        }
        let raw_name = name.into();
        let final_name: Arc<str> = if raw_name.is_empty() {
            Arc::from("default")
        } else {
            Arc::from(raw_name)
        };
        Ok(Self {
            name: final_name,
            max_concurrency,
            wait_timeout_seconds,
            clock: clock.unwrap_or_else(default_clock),
            metrics: metrics.unwrap_or_else(noop_metrics),
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
            in_flight: Arc::new(AtomicUsize::new(0)),
        })
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub const fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    #[must_use]
    pub const fn wait_timeout_seconds(&self) -> Option<f64> {
        self.wait_timeout_seconds
    }

    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn available(&self) -> usize {
        self.max_concurrency.saturating_sub(self.in_flight())
    }

    /// Acquires a bulkhead slot, returning an RAII [`LimiterPermit`].
    pub async fn acquire(&self, context: Option<OperationContext>) -> ArgusResult<LimiterPermit> {
        let ctx = context.or_else(get_current_context);
        if let Some(c) = &ctx {
            c.check_active(&*self.clock)?;
        }

        // Fast path: non-blocking try_acquire avoids timer & select overhead when capacity is free.
        let permit = if let Ok(p) = self.semaphore.clone().try_acquire_owned() {
            p
        } else {
            let mut effective_wait = self.wait_timeout_seconds;
            if let Some(c) = &ctx
                && let Some(rem) = c.remaining_seconds(&*self.clock)
            {
                effective_wait = Some(effective_wait.map_or(rem, |w| w.min(rem)));
            }

            if let Some(w) = effective_wait
                && w <= 0.0
            {
                self.metrics.increment(
                    "limiter_rejected_total",
                    1.0,
                    Some(&[("limiter", &*self.name)]),
                );
                return Err(ArgusError::backpressure(format!(
                    "Concurrency limit reached for {:?}",
                    &*self.name
                ))
                .with_detail("limiter", json!(&*self.name))
                .with_detail("max_concurrency", json!(self.max_concurrency)));
            }

            let sem = self.semaphore.clone();
            match (effective_wait, &ctx) {
                (None, None) => sem.acquire_owned().await.map_err(|_| {
                    ArgusError::backpressure(format!("Limiter {:?} closed", self.name))
                })?,
                (None, Some(c)) => {
                    tokio::select! {
                        biased;
                        () = c.wait_canceled() => {
                            return Err(ArgusError::canceled(
                                "Operation canceled while waiting for concurrency slot",
                            )
                            .with_detail("limiter", json!(&*self.name))
                            .with_detail("correlation_id", json!(c.correlation_id)));
                        }
                        res = sem.acquire_owned() => {
                            res.map_err(|_| ArgusError::backpressure(format!("Limiter {:?} closed", self.name)))?
                        }
                    }
                }
                (Some(wait_sec), None) => {
                    let sleep_fut = async {
                        if self.clock.supports_virtual_timers() {
                            self.clock.sleep(wait_sec).await;
                        } else {
                            tokio::time::sleep(Duration::from_secs_f64(wait_sec)).await;
                        }
                    };
                    tokio::select! {
                        biased;
                        res = sem.acquire_owned() => {
                            res.map_err(|_| ArgusError::backpressure(format!("Limiter {:?} closed", self.name)))?
                        }
                        () = sleep_fut => {
                            self.metrics.increment(
                                "limiter_rejected_total",
                                1.0,
                                Some(&[("limiter", &*self.name)]),
                            );
                            return Err(ArgusError::backpressure(format!(
                                "Timed out waiting for concurrency slot on {:?}",
                                &*self.name
                            ))
                            .with_detail("limiter", json!(&*self.name))
                            .with_detail("max_concurrency", json!(self.max_concurrency)));
                        }
                    }
                }
                (Some(wait_sec), Some(c)) => {
                    let sleep_fut = async {
                        if self.clock.supports_virtual_timers() {
                            self.clock.sleep(wait_sec).await;
                        } else {
                            tokio::time::sleep(Duration::from_secs_f64(wait_sec)).await;
                        }
                    };
                    tokio::select! {
                        biased;
                        () = c.wait_canceled() => {
                            return Err(ArgusError::canceled(
                                "Operation canceled while waiting for concurrency slot",
                            )
                            .with_detail("limiter", json!(&*self.name))
                            .with_detail("correlation_id", json!(c.correlation_id)));
                        }
                        res = sem.acquire_owned() => {
                            res.map_err(|_| ArgusError::backpressure(format!("Limiter {:?} closed", self.name)))?
                        }
                        () = sleep_fut => {
                            self.metrics.increment(
                                "limiter_rejected_total",
                                1.0,
                                Some(&[("limiter", &*self.name)]),
                            );
                            if c.is_expired(&*self.clock) {
                                return Err(ArgusError::timeout(
                                    "Operation deadline expired while waiting for concurrency slot",
                                )
                                .with_detail("limiter", json!(&*self.name))
                                .with_detail("correlation_id", json!(c.correlation_id)));
                            }
                            return Err(ArgusError::backpressure(format!(
                                "Timed out waiting for concurrency slot on {:?}",
                                &*self.name
                            ))
                            .with_detail("limiter", json!(&*self.name))
                            .with_detail("max_concurrency", json!(self.max_concurrency)));
                        }
                    }
                }
            }
        };

        let cur = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        self.metrics.gauge(
            "limiter_in_flight",
            cur as f64,
            Some(&[("limiter", &*self.name)]),
        );
        Ok(LimiterPermit {
            _permit: permit,
            in_flight: self.in_flight.clone(),
            metrics: self.metrics.clone(),
            name: self.name.clone(),
        })
    }

    /// Executes `fn_op` while holding a bulkhead permit.
    pub async fn run<F, Fut, T>(
        &self,
        context: Option<OperationContext>,
        fn_op: F,
    ) -> ArgusResult<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = ArgusResult<T>>,
    {
        let _permit = self.acquire(context).await?;
        fn_op().await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BulkheadSnapshot {
    pub max_concurrency: usize,
    pub in_flight: usize,
    pub available: usize,
}

/// Central registry managing isolated bulkheads per dependency.
pub struct BulkheadRegistry {
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    limiters: Mutex<BTreeMap<String, Arc<ConcurrencyLimiter>>>,
}

impl BulkheadRegistry {
    #[must_use]
    pub fn new(clock: Option<Arc<dyn Clock>>, metrics: Option<Arc<dyn Metrics>>) -> Self {
        Self {
            clock: clock.unwrap_or_else(default_clock),
            metrics: metrics.unwrap_or_else(noop_metrics),
            limiters: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn get_or_create(
        &self,
        name: &str,
        max_concurrency: usize,
        wait_timeout_seconds: Option<f64>,
    ) -> ArgusResult<Arc<ConcurrencyLimiter>> {
        let mut guard = self.limiters.lock();
        if let Some(existing) = guard.get(name) {
            if existing.max_concurrency() != max_concurrency
                || existing.wait_timeout_seconds() != wait_timeout_seconds
            {
                return Err(ArgusError::configuration(format!(
                    "Bulkhead {name:?} already registered with different settings"
                ))
                .with_detail("name", json!(name))
                .with_detail("requested_max_concurrency", json!(max_concurrency))
                .with_detail(
                    "existing_max_concurrency",
                    json!(existing.max_concurrency()),
                )
                .with_detail(
                    "requested_wait_timeout_seconds",
                    json!(wait_timeout_seconds),
                )
                .with_detail(
                    "existing_wait_timeout_seconds",
                    json!(existing.wait_timeout_seconds()),
                ));
            }
            return Ok(existing.clone());
        }
        let limiter = Arc::new(ConcurrencyLimiter::new(
            max_concurrency,
            name,
            wait_timeout_seconds,
            Some(self.clock.clone()),
            Some(self.metrics.clone()),
        )?);
        guard.insert(name.to_owned(), limiter.clone());
        Ok(limiter)
    }

    #[must_use]
    pub fn snapshot(&self) -> BTreeMap<String, BulkheadSnapshot> {
        let guard = self.limiters.lock();
        guard
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    BulkheadSnapshot {
                        max_concurrency: v.max_concurrency(),
                        in_flight: v.in_flight(),
                        available: v.available(),
                    },
                )
            })
            .collect()
    }
}
