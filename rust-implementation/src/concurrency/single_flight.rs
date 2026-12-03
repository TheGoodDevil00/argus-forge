use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use tokio::sync::watch;

use crate::core::clock::default_clock;
use crate::core::context::{OperationContext, get_current_context, use_context};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};

/// Result returned by [`SingleFlight::call_detailed`].
#[derive(Debug, Clone)]
pub struct SingleFlightResult<T> {
    pub value: T,
    pub shared: bool,
}

struct Flight<T> {
    rx: watch::Receiver<Option<ArgusResult<T>>>,
    waiters: AtomicUsize,
    total_callers: AtomicUsize,
    abort_handle: tokio::task::AbortHandle,
}

/// Coalesces concurrent identical work by key so cache stampedes / duplicate lookups execute once.
pub struct SingleFlight<T> {
    name: String,
    metrics: Arc<dyn Metrics>,
    flights: Arc<Mutex<HashMap<String, Arc<Flight<T>>>>>,
}

struct FlightWaiterGuard<T> {
    key: String,
    flight: Arc<Flight<T>>,
    flights: Arc<Mutex<HashMap<String, Arc<Flight<T>>>>>,
}

impl<T> Drop for FlightWaiterGuard<T> {
    fn drop(&mut self) {
        let prev = self.flight.waiters.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            let mut map = self.flights.lock();
            if let Some(cur) = map.get(&self.key)
                && Arc::ptr_eq(cur, &self.flight)
            {
                map.remove(&self.key);
            }
            self.flight.abort_handle.abort();
        }
    }
}

impl<T> SingleFlight<T>
where
    T: Clone + Send + Sync + 'static,
{
    #[must_use]
    pub fn new(name: impl Into<String>, metrics: Option<Arc<dyn Metrics>>) -> Self {
        let raw = name.into();
        Self {
            name: if raw.is_empty() {
                "single_flight".to_owned()
            } else {
                raw
            },
            metrics: metrics.unwrap_or_else(noop_metrics),
            flights: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    #[must_use]
    pub fn in_flight_keys(&self) -> usize {
        self.flights.lock().len()
    }

    /// Executes `fn_op` once for all concurrent callers sharing `key`, returning whether the flight was coalesced.
    pub async fn call_detailed<F, Fut>(
        &self,
        key: &str,
        fn_op: F,
    ) -> ArgusResult<SingleFlightResult<T>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ArgusResult<T>> + Send + 'static,
    {
        if key.is_empty() {
            return Err(ArgusError::configuration(
                "SingleFlight key must be non-empty",
            ));
        }

        let (flight, is_leader) = {
            let mut map = self.flights.lock();
            if let Some(existing) = map.get(key) {
                existing.waiters.fetch_add(1, Ordering::AcqRel);
                existing.total_callers.fetch_add(1, Ordering::AcqRel);
                (existing.clone(), false)
            } else {
                let (tx, rx) = watch::channel::<Option<ArgusResult<T>>>(None);
                let caller_ctx = get_current_context();
                let leader_ctx = caller_ctx.map(|c| {
                    OperationContext::create(Some(c.correlation_id), None, &*default_clock())
                        .expect("unbounded OperationContext::create cannot fail")
                });
                let key_owned = key.to_owned();
                let flights_ref = self.flights.clone();

                let join_handle = tokio::spawn(async move {
                    let result = match leader_ctx {
                        Some(ctx) => use_context(ctx, fn_op()).await,
                        None => fn_op().await,
                    };
                    let mut guard = flights_ref.lock();
                    guard.remove(&key_owned);
                    drop(guard);
                    let _ = tx.send(Some(result));
                });

                let flight = Arc::new(Flight {
                    rx,
                    waiters: AtomicUsize::new(1),
                    total_callers: AtomicUsize::new(1),
                    abort_handle: join_handle.abort_handle(),
                });
                map.insert(key.to_owned(), flight.clone());
                (flight, true)
            }
        };

        if is_leader {
            self.metrics.increment(
                "single_flight_leaders_total",
                1.0,
                Some(&[("group", self.name.as_str())]),
            );
        } else {
            self.metrics.increment(
                "single_flight_coalesced_total",
                1.0,
                Some(&[("group", self.name.as_str())]),
            );
        }

        let _guard = FlightWaiterGuard {
            key: key.to_owned(),
            flight: flight.clone(),
            flights: self.flights.clone(),
        };

        let mut rx = flight.rx.clone();
        loop {
            if let Some(res) = rx.borrow_and_update().as_ref() {
                let shared = flight.total_callers.load(Ordering::Acquire) > 1;
                return res
                    .clone()
                    .map(|value| SingleFlightResult { value, shared });
            }
            if rx.changed().await.is_err() {
                return Err(ArgusError::canceled(
                    "SingleFlight leader terminated unexpectedly",
                ));
            }
        }
    }

    pub async fn call<F, Fut>(&self, key: &str, fn_op: F) -> ArgusResult<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ArgusResult<T>> + Send + 'static,
    {
        self.call_detailed(key, fn_op).await.map(|r| r.value)
    }
}
