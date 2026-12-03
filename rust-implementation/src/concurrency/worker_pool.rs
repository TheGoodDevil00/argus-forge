use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::{Mutex as AsyncMutex, Semaphore, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::core::clock::{Clock, default_clock};
use crate::core::context::{OperationContext, get_current_context, use_context};
use crate::core::errors::{ArgusError, ArgusResult, ErrorCode};
use crate::core::lifecycle::{HealthReport, HealthStatus, Lifecycle};
use crate::core::metrics::{Metrics, noop_metrics};

enum TaskOutcome {
    Completed,
    Failed,
    Canceled,
}

type TaskFuture = Pin<Box<dyn Future<Output = TaskOutcome> + Send>>;

struct WorkItem {
    fut: TaskFuture,
}

struct QueueState {
    items: VecDeque<WorkItem>,
    draining: bool,
}

struct PoolRuntime {
    queue: Arc<Mutex<QueueState>>,
    space_sem: Arc<Semaphore>,
    item_sem: Arc<Semaphore>,
    workers: Vec<JoinHandle<()>>,
    cancel_token: CancellationToken,
}

/// Bounded async worker pool with backpressure, context propagation, and drain-on-shutdown.
pub struct WorkerPool {
    name: Arc<str>,
    worker_count: usize,
    max_queue_size: usize,
    enqueue_timeout_seconds: Option<f64>,
    drain_timeout_seconds: Option<f64>,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    runtime: Mutex<Option<PoolRuntime>>,
    stop_lock: AsyncMutex<()>,
    running: AtomicBool,
    accepting: AtomicBool,
    queue_depth: Arc<AtomicUsize>,
    active_workers: Arc<AtomicUsize>,
}

impl WorkerPool {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        worker_count: usize,
        max_queue_size: usize,
        name: impl Into<String>,
        enqueue_timeout_seconds: Option<f64>,
        drain_timeout_seconds: Option<f64>,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        if worker_count < 1 {
            return Err(ArgusError::configuration("worker_count must be >= 1")
                .with_detail("worker_count", json!(worker_count)));
        }
        if max_queue_size < 1 {
            return Err(ArgusError::configuration("max_queue_size must be >= 1")
                .with_detail("max_queue_size", json!(max_queue_size)));
        }
        if let Some(t) = enqueue_timeout_seconds
            && (!t.is_finite() || t < 0.0)
        {
            return Err(ArgusError::configuration(
                "enqueue_timeout_seconds must be a finite number >= 0",
            )
            .with_detail("enqueue_timeout_seconds", json!(t)));
        }
        if let Some(t) = drain_timeout_seconds
            && (!t.is_finite() || t < 0.0)
        {
            return Err(ArgusError::configuration(
                "drain_timeout_seconds must be a finite number >= 0",
            )
            .with_detail("drain_timeout_seconds", json!(t)));
        }

        let raw = name.into();
        let final_name: Arc<str> = if raw.is_empty() {
            Arc::from("worker_pool")
        } else {
            Arc::from(raw)
        };
        Ok(Self {
            name: final_name,
            worker_count,
            max_queue_size,
            enqueue_timeout_seconds,
            drain_timeout_seconds,
            clock: clock.unwrap_or_else(default_clock),
            metrics: metrics.unwrap_or_else(noop_metrics),
            runtime: Mutex::new(None),
            stop_lock: AsyncMutex::new(()),
            running: AtomicBool::new(false),
            accepting: AtomicBool::new(false),
            queue_depth: Arc::new(AtomicUsize::new(0)),
            active_workers: Arc::new(AtomicUsize::new(0)),
        })
    }

    #[must_use]
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn queue_depth(&self) -> usize {
        self.queue_depth.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn active_workers(&self) -> usize {
        self.active_workers.load(Ordering::Acquire)
    }

    /// Starts the pool workers (idempotent).
    pub async fn start_pool(&self) -> ArgusResult<()> {
        let _life_guard = self.stop_lock.lock().await;
        {
            let rt_guard = self.runtime.lock();
            if self.running.load(Ordering::Acquire) && rt_guard.is_some() {
                return Ok(());
            }
        }

        let queue = Arc::new(Mutex::new(QueueState {
            items: VecDeque::with_capacity(self.max_queue_size.min(4096)),
            draining: false,
        }));
        let space_sem = Arc::new(Semaphore::new(self.max_queue_size));
        let item_sem = Arc::new(Semaphore::new(0));
        let cancel_token = CancellationToken::new();
        let mut workers = Vec::with_capacity(self.worker_count);

        for _ in 0..self.worker_count {
            let q_clone = queue.clone();
            let space_clone = space_sem.clone();
            let item_clone = item_sem.clone();
            let cancel_clone = cancel_token.clone();
            let metrics = self.metrics.clone();
            let queue_depth = self.queue_depth.clone();
            let active_workers = self.active_workers.clone();
            let pool_name = self.name.clone();

            let handle = tokio::spawn(async move {
                loop {
                    let permit = tokio::select! {
                        biased;
                        () = cancel_clone.cancelled() => break,
                        res = item_clone.acquire() => match res {
                            Ok(p) => p,
                            Err(_) => break,
                        },
                    };
                    permit.forget();

                    let (popped, close_after) = {
                        let mut state = q_clone.lock();
                        let item = state.items.pop_front();
                        let close = state.draining && state.items.is_empty();
                        (item, close)
                    };
                    if close_after {
                        item_clone.close();
                    }

                    let Some(item) = popped else {
                        continue;
                    };
                    space_clone.add_permits(1);

                    let qd = queue_depth.fetch_sub(1, Ordering::AcqRel).saturating_sub(1);
                    metrics.gauge(
                        "worker_pool_queue_depth",
                        qd as f64,
                        Some(&[("pool", &*pool_name)]),
                    );

                    let active = active_workers.fetch_add(1, Ordering::AcqRel) + 1;
                    metrics.gauge(
                        "worker_pool_active_workers",
                        active as f64,
                        Some(&[("pool", &*pool_name)]),
                    );

                    match item.fut.await {
                        TaskOutcome::Completed => metrics.increment(
                            "worker_pool_completed_total",
                            1.0,
                            Some(&[("pool", &*pool_name)]),
                        ),
                        TaskOutcome::Failed => metrics.increment(
                            "worker_pool_failed_total",
                            1.0,
                            Some(&[("pool", &*pool_name)]),
                        ),
                        TaskOutcome::Canceled => {}
                    }

                    let active_after = active_workers.fetch_sub(1, Ordering::AcqRel) - 1;
                    metrics.gauge(
                        "worker_pool_active_workers",
                        active_after as f64,
                        Some(&[("pool", &*pool_name)]),
                    );
                }
            });
            workers.push(handle);
        }

        self.accepting.store(true, Ordering::Release);
        self.running.store(true, Ordering::Release);
        *self.runtime.lock() = Some(PoolRuntime {
            queue,
            space_sem,
            item_sem,
            workers,
            cancel_token,
        });
        Ok(())
    }

    fn reject_not_accepting(&self) -> ArgusError {
        self.metrics.increment(
            "worker_pool_rejected_total",
            1.0,
            Some(&[("pool", &*self.name)]),
        );
        ArgusError::backpressure(format!(
            "Worker pool {:?} is not accepting work",
            &*self.name
        ))
        .with_detail("pool", json!(&*self.name))
    }

    async fn enqueue_item(
        &self,
        item: WorkItem,
        context: Option<&OperationContext>,
    ) -> ArgusResult<()> {
        if !self.running.load(Ordering::Acquire) || !self.accepting.load(Ordering::Acquire) {
            return Err(self.reject_not_accepting());
        }

        if let Some(ctx) = context {
            ctx.check_active(&*self.clock)?;
        }

        let (queue, space_sem, item_sem) = {
            let guard = self.runtime.lock();
            match guard.as_ref() {
                Some(rt) => (rt.queue.clone(), rt.space_sem.clone(), rt.item_sem.clone()),
                None => return Err(self.reject_not_accepting()),
            }
        };

        // Fast path: wait-free permit check avoids timers/futures whenever queue has capacity.
        let permit = if let Ok(p) = space_sem.clone().try_acquire_owned() {
            p
        } else {
            let mut effective_wait = self.enqueue_timeout_seconds;
            if let Some(ctx) = context
                && let Some(rem) = ctx.remaining_seconds(&*self.clock)
            {
                effective_wait = Some(effective_wait.map_or(rem, |w| w.min(rem)));
            }

            if let Some(w) = effective_wait
                && w <= 0.0
            {
                self.metrics.increment(
                    "worker_pool_rejected_total",
                    1.0,
                    Some(&[("pool", &*self.name)]),
                );
                return Err(ArgusError::backpressure(format!(
                    "Worker pool {:?} queue is full",
                    &*self.name
                ))
                .with_detail("pool", json!(&*self.name))
                .with_detail("max_queue_size", json!(self.max_queue_size)));
            }

            let res = match (effective_wait, context) {
                (None, None) => space_sem.acquire_owned().await,
                (None, Some(c)) => {
                    tokio::select! {
                        biased;
                        () = c.wait_canceled() => {
                            return Err(ArgusError::canceled(
                                "Operation canceled while waiting for worker queue",
                            )
                            .with_detail("pool", json!(&*self.name))
                            .with_detail("correlation_id", json!(c.correlation_id)));
                        }
                        r = space_sem.acquire_owned() => r,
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
                        r = space_sem.acquire_owned() => r,
                        () = sleep_fut => {
                            self.metrics.increment(
                                "worker_pool_rejected_total",
                                1.0,
                                Some(&[("pool", &*self.name)]),
                            );
                            return Err(ArgusError::backpressure(format!(
                                "Timed out waiting for worker queue on {:?}",
                                &*self.name
                            ))
                            .with_detail("pool", json!(&*self.name))
                            .with_detail("max_queue_size", json!(self.max_queue_size)));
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
                                "Operation canceled while waiting for worker queue",
                            )
                            .with_detail("pool", json!(&*self.name))
                            .with_detail("correlation_id", json!(c.correlation_id)));
                        }
                        r = space_sem.acquire_owned() => r,
                        () = sleep_fut => {
                            self.metrics.increment(
                                "worker_pool_rejected_total",
                                1.0,
                                Some(&[("pool", &*self.name)]),
                            );
                            if c.is_expired(&*self.clock) {
                                return Err(ArgusError::timeout(
                                    "Operation deadline expired while waiting for worker queue",
                                )
                                .with_detail("pool", json!(&*self.name))
                                .with_detail("correlation_id", json!(c.correlation_id)));
                            }
                            return Err(ArgusError::backpressure(format!(
                                "Timed out waiting for worker queue on {:?}",
                                &*self.name
                            ))
                            .with_detail("pool", json!(&*self.name))
                            .with_detail("max_queue_size", json!(self.max_queue_size)));
                        }
                    }
                }
            };

            match res {
                Ok(p) => p,
                Err(_) => return Err(self.reject_not_accepting()),
            }
        };

        {
            let mut state = queue.lock();
            if state.draining || !self.accepting.load(Ordering::Acquire) {
                return Err(self.reject_not_accepting());
            }
            state.items.push_back(item);
        }
        permit.forget();
        item_sem.add_permits(1);

        let qd = self.queue_depth.fetch_add(1, Ordering::AcqRel) + 1;
        self.metrics.gauge(
            "worker_pool_queue_depth",
            qd as f64,
            Some(&[("pool", &*self.name)]),
        );
        Ok(())
    }

    /// Submits a typed async job and awaits its result.
    pub async fn submit<F, Fut, T>(
        &self,
        context: Option<OperationContext>,
        fn_op: F,
    ) -> ArgusResult<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ArgusResult<T>> + Send + 'static,
        T: Send + 'static,
    {
        let ctx = context.or_else(get_current_context);
        let (reply_tx, reply_rx) = oneshot::channel();
        let ctx_for_task = ctx.clone();

        let fut: TaskFuture = Box::pin(async move {
            if reply_tx.is_closed() {
                return TaskOutcome::Canceled;
            }
            let res = match ctx_for_task {
                Some(c) => use_context(c, fn_op()).await,
                None => fn_op().await,
            };
            let outcome = match &res {
                Ok(_) => TaskOutcome::Completed,
                Err(err) if err.code == ErrorCode::Canceled => TaskOutcome::Canceled,
                Err(_) => TaskOutcome::Failed,
            };
            let _ = reply_tx.send(res);
            outcome
        });

        self.enqueue_item(WorkItem { fut }, ctx.as_ref()).await?;

        reply_rx
            .await
            .map_err(|_| ArgusError::canceled("Worker pool stopped before job completed"))?
    }

    /// Enqueues an async job without awaiting completion.
    pub async fn submit_fire_and_forget<F, Fut>(
        &self,
        context: Option<OperationContext>,
        fn_op: F,
    ) -> ArgusResult<()>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ArgusResult<()>> + Send + 'static,
    {
        let ctx = context.or_else(get_current_context);
        let ctx_for_task = ctx.clone();
        let fut: TaskFuture = Box::pin(async move {
            let res = match ctx_for_task {
                Some(c) => use_context(c, fn_op()).await,
                None => fn_op().await,
            };
            match res {
                Ok(()) => TaskOutcome::Completed,
                Err(err) if err.code == ErrorCode::Canceled => TaskOutcome::Canceled,
                Err(_) => TaskOutcome::Failed,
            }
        });
        self.enqueue_item(WorkItem { fut }, ctx.as_ref()).await
    }

    /// Stops accepting new jobs, drains queued work up to `drain_timeout_seconds`, and joins workers.
    pub async fn stop_pool(&self) -> ArgusResult<()> {
        let _stop_guard = self.stop_lock.lock().await;
        if !self.running.load(Ordering::Acquire) {
            return Ok(());
        }
        self.accepting.store(false, Ordering::Release);

        let rt_opt = self.runtime.lock().take();
        let Some(rt) = rt_opt else {
            self.running.store(false, Ordering::Release);
            return Ok(());
        };

        let PoolRuntime {
            queue,
            space_sem,
            item_sem,
            mut workers,
            cancel_token,
        } = rt;

        space_sem.close();
        let is_empty = {
            let mut state = queue.lock();
            state.draining = true;
            state.items.is_empty()
        };
        if is_empty {
            item_sem.close();
        }

        let drain_fut = async {
            for handle in &mut workers {
                let _ = handle.await;
            }
        };

        match self.drain_timeout_seconds {
            None => drain_fut.await,
            Some(secs) => {
                if tokio::time::timeout(Duration::from_secs_f64(secs), drain_fut)
                    .await
                    .is_err()
                {
                    cancel_token.cancel();
                    item_sem.close();
                    for handle in workers {
                        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
                    }
                }
            }
        }

        self.queue_depth.store(0, Ordering::Release);
        self.running.store(false, Ordering::Release);
        Ok(())
    }
}

#[async_trait]
impl Lifecycle for WorkerPool {
    fn name(&self) -> &str {
        &self.name
    }

    async fn start(&self) -> ArgusResult<()> {
        self.start_pool().await
    }

    async fn stop(&self) -> ArgusResult<()> {
        self.stop_pool().await
    }

    async fn health_check(&self) -> HealthReport {
        if !self.is_running() {
            return HealthReport::new(&*self.name, HealthStatus::Unhealthy)
                .with_detail("running", json!(false));
        }
        let qd = self.queue_depth();
        let status = if qd >= self.max_queue_size {
            HealthStatus::Degraded
        } else {
            HealthStatus::Healthy
        };
        HealthReport::new(&*self.name, status)
            .with_detail("worker_count", json!(self.worker_count))
            .with_detail("active_workers", json!(self.active_workers()))
            .with_detail("queue_depth", json!(qd))
            .with_detail("max_queue_size", json!(self.max_queue_size))
    }
}
