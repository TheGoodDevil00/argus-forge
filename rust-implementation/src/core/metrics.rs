use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use super::clock::Clock;

pub type Tags = BTreeMap<String, String>;

/// Lightweight telemetry sink interface matching `spec/components/errors-and-telemetry.md`.
/// Uses `&[(&str, &str)]` slices so `NoopMetrics` incurs zero allocations on hot paths.
pub trait Metrics: Send + Sync {
    fn increment(&self, name: &str, value: f64, tags: Option<&[(&str, &str)]>);
    fn gauge(&self, name: &str, value: f64, tags: Option<&[(&str, &str)]>);
    fn observe(&self, name: &str, value: f64, tags: Option<&[(&str, &str)]>);
}

/// Zero-overhead default metrics implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopMetrics;

impl Metrics for NoopMetrics {
    #[inline]
    fn increment(&self, _name: &str, _value: f64, _tags: Option<&[(&str, &str)]>) {}

    #[inline]
    fn gauge(&self, _name: &str, _value: f64, _tags: Option<&[(&str, &str)]>) {}

    #[inline]
    fn observe(&self, _name: &str, _value: f64, _tags: Option<&[(&str, &str)]>) {}
}

static NOOP_METRICS: OnceLock<Arc<dyn Metrics>> = OnceLock::new();

/// Returns a shared singleton [`NoopMetrics`].
#[must_use]
pub fn noop_metrics() -> Arc<dyn Metrics> {
    NOOP_METRICS.get_or_init(|| Arc::new(NoopMetrics)).clone()
}

/// Measures the elapsed duration of an operation (in seconds) and emits `metrics.observe(name, elapsed, tags)`
/// even when the closure returns an error.
pub async fn measure_duration<F, Fut, T>(
    metrics: &dyn Metrics,
    name: &str,
    tags: Option<&[(&str, &str)]>,
    clock: &dyn Clock,
    f: F,
) -> T
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = T>,
{
    let start = clock.monotonic();
    let result = f().await;
    let elapsed = (clock.monotonic() - start).max(0.0);
    metrics.observe(name, elapsed, tags);
    result
}
