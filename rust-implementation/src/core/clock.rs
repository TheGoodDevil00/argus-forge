use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};

/// Injectable clock abstraction for monotonic elapsed/deadline math, wall UTC timestamps, and async sleep.
#[async_trait]
pub trait Clock: Send + Sync {
    /// Returns monotonic seconds since an arbitrary fixed epoch.
    fn monotonic(&self) -> f64;

    /// Returns the current UTC wall-clock timestamp.
    fn utc_now(&self) -> DateTime<Utc>;

    /// Sleeps asynchronously for `seconds` (or yields when `<= 0`).
    async fn sleep(&self, seconds: f64);

    /// Whether this clock uses manual virtual timers (for deterministic testing).
    fn supports_virtual_timers(&self) -> bool {
        false
    }
}

/// Stateless production clock backed by `std::time::Instant`, `chrono::Utc`, and `tokio::time::sleep`.
#[derive(Debug, Default)]
pub struct SystemClock {
    origin: OnceLock<Instant>,
}

impl SystemClock {
    /// Creates a new `SystemClock`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            origin: OnceLock::new(),
        }
    }
}

#[async_trait]
impl Clock for SystemClock {
    fn monotonic(&self) -> f64 {
        let start = self.origin.get_or_init(Instant::now);
        start.elapsed().as_secs_f64()
    }

    fn utc_now(&self) -> DateTime<Utc> {
        Utc::now()
    }

    async fn sleep(&self, seconds: f64) {
        if !seconds.is_finite() || seconds <= 0.0 {
            tokio::task::yield_now().await;
            return;
        }
        tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
    }
}

static DEFAULT_SYSTEM_CLOCK: OnceLock<Arc<dyn Clock>> = OnceLock::new();

/// Returns a shared singleton `SystemClock`.
#[must_use]
pub fn default_clock() -> Arc<dyn Clock> {
    DEFAULT_SYSTEM_CLOCK
        .get_or_init(|| Arc::new(SystemClock::new()))
        .clone()
}
