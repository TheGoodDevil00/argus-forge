use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;

use parking_lot::Mutex;
use serde_json::json;

use crate::core::clock::{Clock, default_clock};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};

use super::engine::DatabaseEngine;
use super::session::{DbTx, IsolationLevel, SessionOptions, TxFuture, session_scope};

/// Read-replica endpoint with weight, observed replication lag, health state, and optional Availability Zone.
pub struct ReplicaEndpoint {
    pub name: String,
    pub engine: Arc<DatabaseEngine>,
    pub weight: usize,
    pub lag_seconds: f64,
    pub healthy: bool,
    pub availability_zone: Option<String>,
}

impl ReplicaEndpoint {
    pub fn new(
        name: impl Into<String>,
        engine: Arc<DatabaseEngine>,
        weight: usize,
    ) -> ArgusResult<Self> {
        let n = name.into();
        if n.is_empty() {
            return Err(ArgusError::configuration("Replica name must be non-empty"));
        }
        if weight < 1 {
            return Err(ArgusError::configuration("Replica weight must be >= 1")
                .with_detail("weight", json!(weight)));
        }
        Ok(Self {
            name: n,
            engine,
            weight,
            lag_seconds: 0.0,
            healthy: true,
            availability_zone: None,
        })
    }

    #[must_use]
    pub fn with_availability_zone(mut self, az: impl Into<String>) -> Self {
        let trimmed = az.into().trim().to_owned();
        self.availability_zone = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        };
        self
    }
}

struct StickyEntry {
    deadline: f64,
    seq: u64,
}

struct RouterState {
    replicas: Vec<ReplicaEndpoint>,
    rr_cursor: usize,
    recent_writes: HashMap<String, StickyEntry>,
    order: VecDeque<(String, u64)>,
    seq: u64,
}

/// Primary/replica read-write router with lag awareness, live health probing, and bounded primary stickiness.
pub struct ReadWriteRouter {
    primary: Arc<DatabaseEngine>,
    max_replica_lag_seconds: f64,
    sticky_primary_seconds: f64,
    max_sticky_keys: usize,
    local_availability_zone: Option<String>,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    state: Mutex<RouterState>,
}

impl ReadWriteRouter {
    pub fn new(
        primary: Arc<DatabaseEngine>,
        replicas: Vec<ReplicaEndpoint>,
        max_replica_lag_seconds: f64,
        sticky_primary_seconds: f64,
        max_sticky_keys: usize,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        if !max_replica_lag_seconds.is_finite() || max_replica_lag_seconds < 0.0 {
            return Err(ArgusError::configuration(
                "max_replica_lag_seconds must be >= 0",
            ));
        }
        if !sticky_primary_seconds.is_finite() || sticky_primary_seconds < 0.0 {
            return Err(ArgusError::configuration(
                "sticky_primary_seconds must be >= 0",
            ));
        }
        if max_sticky_keys < 1 {
            return Err(ArgusError::configuration("max_sticky_keys must be >= 1"));
        }
        Ok(Self {
            primary,
            max_replica_lag_seconds,
            sticky_primary_seconds,
            max_sticky_keys,
            local_availability_zone: None,
            clock: clock.unwrap_or_else(default_clock),
            metrics: metrics.unwrap_or_else(noop_metrics),
            state: Mutex::new(RouterState {
                replicas,
                rr_cursor: 0,
                recent_writes: HashMap::new(),
                order: VecDeque::new(),
                seq: 0,
            }),
        })
    }

    #[must_use]
    pub fn with_local_availability_zone(mut self, az: impl Into<String>) -> Self {
        let trimmed = az.into().trim().to_owned();
        self.local_availability_zone = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        };
        self
    }

    pub fn mark_write(&self, sticky_key: &str) {
        if sticky_key.is_empty() || self.sticky_primary_seconds <= 0.0 {
            return;
        }
        let now = self.clock.monotonic();
        let deadline = now + self.sticky_primary_seconds;
        let mut st = self.state.lock();
        st.seq = st.seq.wrapping_add(1);
        let seq = st.seq;
        st.recent_writes
            .insert(sticky_key.to_owned(), StickyEntry { deadline, seq });
        st.order.push_back((sticky_key.to_owned(), seq));

        if st.recent_writes.len() > self.max_sticky_keys {
            st.recent_writes.retain(|_, v| v.deadline > now);
            while st.recent_writes.len() > self.max_sticky_keys {
                let Some((old_k, old_seq)) = st.order.pop_front() else {
                    break;
                };
                if st
                    .recent_writes
                    .get(&old_k)
                    .is_some_and(|e| e.seq == old_seq)
                {
                    st.recent_writes.remove(&old_k);
                }
            }
        }
    }

    fn is_sticky_primary(&self, sticky_key: Option<&str>) -> bool {
        let Some(k) = sticky_key else {
            return false;
        };
        if k.is_empty() {
            return false;
        }
        let now = self.clock.monotonic();
        let mut st = self.state.lock();
        let Some(entry) = st.recent_writes.get(k) else {
            return false;
        };
        if now >= entry.deadline {
            st.recent_writes.remove(k);
            return false;
        }
        st.seq = st.seq.wrapping_add(1);
        let seq = st.seq;
        if let Some(entry_mut) = st.recent_writes.get_mut(k) {
            entry_mut.seq = seq;
        }
        st.order.push_back((k.to_owned(), seq));
        true
    }

    /// Probes every replica's health (and optional replication lag), updating routing state.
    pub async fn probe_replicas<F, Fut>(&self, mut lag_probe: Option<F>) -> HashMap<String, bool>
    where
        F: FnMut(&DatabaseEngine) -> Fut,
        Fut: Future<Output = ArgusResult<f64>>,
    {
        let engines: Vec<(String, Arc<DatabaseEngine>)> = {
            let st = self.state.lock();
            st.replicas
                .iter()
                .map(|r| (r.name.clone(), r.engine.clone()))
                .collect()
        };

        let mut results = Vec::with_capacity(engines.len());
        for (name, eng) in engines {
            let res: ArgusResult<Option<f64>> = match lag_probe.as_mut() {
                Some(probe) => probe(&eng).await.map(|l| Some(l.max(0.0))),
                None => eng.ping().await.map(|()| None),
            };
            results.push((name, res));
        }

        let mut status = HashMap::new();
        let mut st = self.state.lock();
        for (name, res) in results {
            if let Some(rep) = st.replicas.iter_mut().find(|r| r.name == name) {
                match res {
                    Ok(Some(lag)) => {
                        rep.lag_seconds = lag;
                        rep.healthy = true;
                    }
                    Ok(None) => {
                        rep.healthy = true;
                    }
                    Err(_) => {
                        rep.healthy = false;
                    }
                }
                status.insert(name, rep.healthy);
            }
        }
        status
    }

    #[must_use]
    pub fn select_read_engine(&self, sticky_key: Option<&str>) -> (String, Arc<DatabaseEngine>) {
        if self.is_sticky_primary(sticky_key) {
            self.metrics.increment(
                "db_route_total",
                1.0,
                Some(&[("target", "primary"), ("reason", "sticky")]),
            );
            return ("primary".to_owned(), self.primary.clone());
        }

        let mut st = self.state.lock();
        let mut local_eligible: Vec<usize> = Vec::new();
        let mut remote_eligible: Vec<usize> = Vec::new();
        for (idx, rep) in st.replicas.iter().enumerate() {
            if rep.healthy && rep.lag_seconds <= self.max_replica_lag_seconds {
                let is_local = self
                    .local_availability_zone
                    .as_ref()
                    .is_some_and(|local_az| rep.availability_zone.as_ref() == Some(local_az));
                let target = if is_local {
                    &mut local_eligible
                } else {
                    &mut remote_eligible
                };
                for _ in 0..rep.weight {
                    target.push(idx);
                }
            }
        }
        let eligible = if local_eligible.is_empty() {
            remote_eligible
        } else {
            local_eligible
        };
        if eligible.is_empty() {
            self.metrics.increment(
                "db_route_total",
                1.0,
                Some(&[("target", "primary"), ("reason", "fallback")]),
            );
            return ("primary".to_owned(), self.primary.clone());
        }
        let chosen_idx = eligible[st.rr_cursor % eligible.len()];
        st.rr_cursor = (st.rr_cursor + 1) % eligible.len();
        let name = st.replicas[chosen_idx].name.clone();
        let eng = st.replicas[chosen_idx].engine.clone();
        self.metrics.increment(
            "db_route_total",
            1.0,
            Some(&[("target", name.as_str()), ("reason", "replica")]),
        );
        (name, eng)
    }

    pub async fn write_session<F, T>(
        &self,
        isolation_level: Option<IsolationLevel>,
        sticky_key: Option<&str>,
        fn_op: F,
    ) -> ArgusResult<T>
    where
        F: for<'tx, 'conn> FnOnce(&'tx mut DbTx<'conn>) -> TxFuture<'tx, T> + Send,
        T: Send,
    {
        self.metrics.increment(
            "db_route_total",
            1.0,
            Some(&[("target", "primary"), ("reason", "write")]),
        );
        let res = session_scope(
            &self.primary,
            SessionOptions {
                isolation_level,
                read_only: false,
            },
            fn_op,
        )
        .await?;
        if let Some(sk) = sticky_key
            && !sk.is_empty()
        {
            self.mark_write(sk);
        }
        Ok(res)
    }

    pub async fn read_session<F, T>(
        &self,
        sticky_key: Option<&str>,
        isolation_level: Option<IsolationLevel>,
        fn_op: F,
    ) -> ArgusResult<T>
    where
        F: for<'tx, 'conn> FnOnce(&'tx mut DbTx<'conn>) -> TxFuture<'tx, T> + Send,
        T: Send,
    {
        let (_, eng) = self.select_read_engine(sticky_key);
        session_scope(
            &eng,
            SessionOptions {
                isolation_level,
                read_only: true,
            },
            fn_op,
        )
        .await
    }
}
