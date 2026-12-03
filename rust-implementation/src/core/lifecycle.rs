use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::errors::{ArgusError, ArgusResult};

/// Health state reported by a managed [`Lifecycle`] component.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HealthStatus {
    Healthy,
    Degraded,
    Unhealthy,
}

impl HealthStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "HEALTHY",
            Self::Degraded => "DEGRADED",
            Self::Unhealthy => "UNHEALTHY",
        }
    }
}

impl std::fmt::Display for HealthStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Health report emitted by a [`Lifecycle`] component.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthReport {
    pub name: String,
    pub status: HealthStatus,
    pub details: BTreeMap<String, Value>,
}

impl HealthReport {
    /// Constructs a new [`HealthReport`] with empty details.
    #[must_use]
    pub fn new(name: impl Into<String>, status: HealthStatus) -> Self {
        Self {
            name: name.into(),
            status,
            details: BTreeMap::new(),
        }
    }

    /// Attaches a detail entry.
    #[must_use]
    pub fn with_detail(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.details.insert(key.into(), value.into());
        self
    }

    /// Replaces/extends details.
    #[must_use]
    pub fn with_details(mut self, details: BTreeMap<String, Value>) -> Self {
        self.details.extend(details);
        self
    }
}

/// Async component lifecycle contract coordinated by [`LifecycleManager`].
#[async_trait]
pub trait Lifecycle: Send + Sync {
    fn name(&self) -> &str;
    async fn start(&self) -> ArgusResult<()>;
    async fn stop(&self) -> ArgusResult<()>;
    async fn health_check(&self) -> HealthReport;
}

/// Coordinates startup, LIFO rollback on boot failure, reverse-order shutdown,
/// and concurrent health probing across stateful components.
pub struct LifecycleManager {
    components: Mutex<Vec<Arc<dyn Lifecycle>>>,
    started: Mutex<Vec<Arc<dyn Lifecycle>>>,
    stop_timeout: Option<Duration>,
    health_timeout: Option<Duration>,
}

impl LifecycleManager {
    /// Creates a new [`LifecycleManager`].
    pub fn new(
        stop_timeout_seconds: Option<f64>,
        health_timeout_seconds: Option<f64>,
    ) -> ArgusResult<Self> {
        let stop_timeout = match stop_timeout_seconds {
            None => None,
            Some(t) => {
                if !t.is_finite() || t <= 0.0 {
                    return Err(ArgusError::configuration(
                        "stop_timeout_seconds must be a finite number > 0",
                    ));
                }
                Some(Duration::from_secs_f64(t))
            }
        };
        let health_timeout = match health_timeout_seconds {
            None => None,
            Some(t) => {
                if !t.is_finite() || t <= 0.0 {
                    return Err(ArgusError::configuration(
                        "health_timeout_seconds must be a finite number > 0",
                    ));
                }
                Some(Duration::from_secs_f64(t))
            }
        };
        Ok(Self {
            components: Mutex::new(Vec::new()),
            started: Mutex::new(Vec::new()),
            stop_timeout,
            health_timeout,
        })
    }

    /// Creates a [`LifecycleManager`] with default timeouts (`30s` stop, `5s` health).
    #[must_use]
    pub fn with_defaults() -> Self {
        Self {
            components: Mutex::new(Vec::new()),
            started: Mutex::new(Vec::new()),
            stop_timeout: Some(Duration::from_secs(30)),
            health_timeout: Some(Duration::from_secs(5)),
        }
    }

    /// Registers a component in startup order, rejecting duplicate names.
    pub async fn register(&self, component: Arc<dyn Lifecycle>) -> ArgusResult<()> {
        let mut guard = self.components.lock().await;
        if guard.iter().any(|c| c.name() == component.name()) {
            return Err(ArgusError::configuration(format!(
                "Lifecycle component {:?} is already registered",
                component.name()
            ))
            .with_detail("component", json!(component.name())));
        }
        guard.push(component);
        Ok(())
    }

    /// Starts all registered components in order, rolling back already-started components in LIFO order on failure.
    pub async fn start_all(&self) -> ArgusResult<()> {
        let snapshot = self.components.lock().await.clone();
        for component in snapshot {
            {
                let started = self.started.lock().await;
                if started.iter().any(|s| s.name() == component.name()) {
                    continue;
                }
            }
            if let Err(err) = component.start().await {
                let _ = self.stop_all().await;
                return Err(err);
            }
            self.started.lock().await.push(component);
        }
        Ok(())
    }

    /// Stops all started components in reverse (LIFO) order, continuing through errors and returning an aggregate failure if any occur.
    pub async fn stop_all(&self) -> ArgusResult<()> {
        let mut errors: Vec<ArgusError> = Vec::new();
        let to_stop: Vec<Arc<dyn Lifecycle>> = {
            let mut started = self.started.lock().await;
            let drained: Vec<_> = started.drain(..).rev().collect();
            drained
        };

        for component in to_stop {
            let res = match self.stop_timeout {
                Some(dur) => match tokio::time::timeout(dur, component.stop()).await {
                    Ok(inner) => inner,
                    Err(_) => Err(ArgusError::timeout(format!(
                        "Lifecycle component {:?} timed out stopping",
                        component.name()
                    ))),
                },
                None => component.stop().await,
            };
            if let Err(err) = res {
                errors.push(err);
            }
        }

        if let Some(first) = errors.first() {
            let messages: Vec<String> = errors.iter().map(ToString::to_string).collect();
            return Err(ArgusError::new(
                first.code,
                format!(
                    "One or more lifecycle components failed to stop: {}",
                    messages.join("; ")
                ),
            )
            .with_detail("errors", json!(messages)));
        }
        Ok(())
    }

    /// Runs health checks concurrently across all registered components.
    pub async fn health_check_all(&self) -> BTreeMap<String, HealthReport> {
        let snapshot = self.components.lock().await.clone();
        let timeout = self.health_timeout;
        let futures = snapshot.into_iter().map(|component| async move {
            let name = component.name().to_owned();
            let report = match timeout {
                Some(dur) => match tokio::time::timeout(dur, component.health_check()).await {
                    Ok(rep) => rep,
                    Err(_) => HealthReport::new(&name, HealthStatus::Unhealthy)
                        .with_detail("error", json!("health check timed out")),
                },
                None => component.health_check().await,
            };
            (name, report)
        });
        let results = join_all(futures).await;
        let mut out = BTreeMap::new();
        let mut seen = HashSet::new();
        for (name, report) in results {
            if seen.insert(name.clone()) {
                out.insert(name, report);
            }
        }
        out
    }
}
