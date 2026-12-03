use std::fmt;
use std::future::Future;
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::core::clock::{Clock, default_clock};
use crate::core::errors::{ArgusError, ArgusResult, ErrorCode};
use crate::core::metrics::{Metrics, noop_metrics};

/// Circuit breaker states defined by `spec/components/circuit-breaker.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

impl CircuitState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Closed => "CLOSED",
            Self::Open => "OPEN",
            Self::HalfOpen => "HALF_OPEN",
        }
    }
}

impl fmt::Display for CircuitState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub type TripPredicate = Arc<dyn Fn(&ArgusError) -> bool + Send + Sync>;

/// Default trip predicate: counts retryable errors except `CircuitOpen` itself.
#[must_use]
pub fn default_trip_predicate(err: &ArgusError) -> bool {
    err.retryable && err.code != ErrorCode::CircuitOpen
}

#[derive(Debug)]
struct BreakerInner {
    state: CircuitState,
    generation: u64,
    failure_count: usize,
    opened_at: Option<f64>,
    half_open_successes: usize,
    half_open_in_flight: usize,
}

/// Generation-isolated circuit breaker matching `spec/components/circuit-breaker.md`.
pub struct CircuitBreaker {
    name: String,
    failure_threshold: usize,
    recovery_timeout_seconds: f64,
    success_threshold: usize,
    half_open_max_calls: usize,
    trip_on: TripPredicate,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    inner: Mutex<BreakerInner>,
}

/// RAII probe guard that ensures a canceled/dropped `HALF_OPEN` probe future frees its slot
/// without tripping the breaker.
struct ProbeGuard<'a> {
    breaker: &'a CircuitBreaker,
    is_probe: bool,
    generation: u64,
    completed: bool,
}

impl<'a> ProbeGuard<'a> {
    fn complete_ok(mut self) {
        self.completed = true;
        self.breaker.on_success(self.is_probe, self.generation);
    }

    fn complete_err(mut self, err: &ArgusError) {
        self.completed = true;
        self.breaker.on_failure(err, self.is_probe, self.generation);
    }
}

impl Drop for ProbeGuard<'_> {
    fn drop(&mut self) {
        if !self.completed && self.is_probe {
            let mut inner = self.breaker.inner.lock();
            if inner.generation == self.generation {
                inner.half_open_in_flight = inner.half_open_in_flight.saturating_sub(1);
            }
        }
    }
}

impl CircuitBreaker {
    /// Creates a new [`CircuitBreaker`] with validated thresholds.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        name: impl Into<String>,
        failure_threshold: usize,
        recovery_timeout_seconds: f64,
        success_threshold: usize,
        half_open_max_calls: usize,
        trip_on: Option<TripPredicate>,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        if failure_threshold < 1 {
            return Err(ArgusError::configuration("failure_threshold must be >= 1")
                .with_detail("failure_threshold", json!(failure_threshold)));
        }
        if !recovery_timeout_seconds.is_finite() || recovery_timeout_seconds <= 0.0 {
            return Err(ArgusError::configuration(
                "recovery_timeout_seconds must be a finite number > 0",
            )
            .with_detail("recovery_timeout_seconds", json!(recovery_timeout_seconds)));
        }
        if success_threshold < 1 {
            return Err(ArgusError::configuration("success_threshold must be >= 1")
                .with_detail("success_threshold", json!(success_threshold)));
        }
        if half_open_max_calls < 1 {
            return Err(
                ArgusError::configuration("half_open_max_calls must be >= 1")
                    .with_detail("half_open_max_calls", json!(half_open_max_calls)),
            );
        }
        let resolved_name = name.into();
        let final_name = if resolved_name.is_empty() {
            "default".to_owned()
        } else {
            resolved_name
        };

        Ok(Self {
            name: final_name,
            failure_threshold,
            recovery_timeout_seconds,
            success_threshold,
            half_open_max_calls,
            trip_on: trip_on.unwrap_or_else(|| Arc::new(default_trip_predicate)),
            clock: clock.unwrap_or_else(default_clock),
            metrics: metrics.unwrap_or_else(noop_metrics),
            inner: Mutex::new(BreakerInner {
                state: CircuitState::Closed,
                generation: 0,
                failure_count: 0,
                opened_at: None,
                half_open_successes: 0,
                half_open_in_flight: 0,
            }),
        })
    }

    fn refresh_state_locked(&self, inner: &mut BreakerInner) -> CircuitState {
        if inner.state == CircuitState::Open
            && let Some(opened_at) = inner.opened_at
        {
            let elapsed = self.clock.monotonic() - opened_at;
            if elapsed >= self.recovery_timeout_seconds {
                self.transition_locked(inner, CircuitState::HalfOpen);
            }
        }
        inner.state
    }

    fn transition_locked(&self, inner: &mut BreakerInner, new_state: CircuitState) {
        let old_state = inner.state;
        if old_state == new_state {
            return;
        }
        inner.state = new_state;
        inner.generation = inner.generation.wrapping_add(1);
        inner.failure_count = 0;
        inner.half_open_successes = 0;
        inner.half_open_in_flight = 0;
        inner.opened_at = if new_state == CircuitState::Open {
            Some(self.clock.monotonic())
        } else {
            None
        };
        self.metrics.increment(
            "circuit_breaker_transitions_total",
            1.0,
            Some(&[
                ("breaker", self.name.as_str()),
                ("from", old_state.as_str()),
                ("to", new_state.as_str()),
            ]),
        );
    }

    /// Returns the current circuit state (lazily promoting `OPEN -> HALF_OPEN` when elapsed).
    #[must_use]
    pub fn state(&self) -> CircuitState {
        let mut inner = self.inner.lock();
        self.refresh_state_locked(&mut inner)
    }

    fn before_call(&self) -> ArgusResult<(bool, u64)> {
        let mut inner = self.inner.lock();
        let current = self.refresh_state_locked(&mut inner);
        if current == CircuitState::Open {
            let remaining = inner.opened_at.map_or(0.0, |opened| {
                (self.recovery_timeout_seconds - (self.clock.monotonic() - opened)).max(0.0)
            });
            self.metrics.increment(
                "circuit_breaker_rejected_total",
                1.0,
                Some(&[("breaker", self.name.as_str())]),
            );
            return Err(ArgusError::circuit_open(
                format!("Circuit breaker {:?} is open", self.name),
                Some(remaining),
            )
            .with_detail("breaker", json!(self.name)));
        }
        if current == CircuitState::HalfOpen {
            if inner.half_open_in_flight >= self.half_open_max_calls {
                self.metrics.increment(
                    "circuit_breaker_rejected_total",
                    1.0,
                    Some(&[("breaker", self.name.as_str())]),
                );
                return Err(ArgusError::circuit_open(
                    format!(
                        "Circuit breaker {:?} is half open and probe capacity is full",
                        self.name
                    ),
                    Some(0.0),
                )
                .with_detail("breaker", json!(self.name)));
            }
            inner.half_open_in_flight += 1;
            return Ok((true, inner.generation));
        }
        Ok((false, inner.generation))
    }

    fn on_success(&self, is_probe: bool, generation: u64) {
        let mut inner = self.inner.lock();
        if inner.generation != generation {
            return;
        }
        if is_probe {
            inner.half_open_in_flight = inner.half_open_in_flight.saturating_sub(1);
        }
        match inner.state {
            CircuitState::HalfOpen => {
                inner.half_open_successes += 1;
                if inner.half_open_successes >= self.success_threshold {
                    self.transition_locked(&mut inner, CircuitState::Closed);
                }
            }
            CircuitState::Closed => {
                inner.failure_count = 0;
            }
            CircuitState::Open => {}
        }
    }

    fn on_failure(&self, err: &ArgusError, is_probe: bool, generation: u64) {
        let mut inner = self.inner.lock();
        if inner.generation != generation {
            return;
        }
        if is_probe {
            inner.half_open_in_flight = inner.half_open_in_flight.saturating_sub(1);
        }
        if !(self.trip_on)(err) {
            return;
        }
        match inner.state {
            CircuitState::HalfOpen => {
                self.transition_locked(&mut inner, CircuitState::Open);
            }
            CircuitState::Closed => {
                inner.failure_count += 1;
                if inner.failure_count >= self.failure_threshold {
                    self.transition_locked(&mut inner, CircuitState::Open);
                }
            }
            CircuitState::Open => {}
        }
    }

    /// Executes `fn_op` guarded by the circuit breaker.
    pub async fn call<F, Fut, T>(&self, fn_op: F) -> ArgusResult<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = ArgusResult<T>>,
    {
        let (is_probe, generation) = self.before_call()?;
        let guard = ProbeGuard {
            breaker: self,
            is_probe,
            generation,
            completed: false,
        };
        match fn_op().await {
            Ok(val) => {
                guard.complete_ok();
                Ok(val)
            }
            Err(err) => {
                guard.complete_err(&err);
                Err(err)
            }
        }
    }
}
