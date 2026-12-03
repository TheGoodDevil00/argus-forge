use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::json;

use crate::core::clock::{Clock, default_clock};
use crate::core::context::{OperationContext, get_current_context};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};

/// Result of a token-bucket rate limit check.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RateLimitDecision {
    pub allowed: bool,
    pub remaining: f64,
    pub retry_after_seconds: f64,
}

#[async_trait]
pub trait RateLimiter: Send + Sync {
    async fn allow(&self, key: &str, tokens: f64) -> ArgusResult<RateLimitDecision>;

    async fn acquire(
        &self,
        key: &str,
        tokens: f64,
        wait: bool,
        context: Option<OperationContext>,
    ) -> ArgusResult<RateLimitDecision>;
}

#[derive(Debug, Clone, Copy)]
struct Bucket {
    tokens: f64,
    last_refill: f64,
    seq: u64,
}

#[derive(Debug)]
struct BucketStore {
    buckets: HashMap<String, Bucket>,
    order: VecDeque<(String, u64)>,
    next_seq: u64,
    max_keys: Option<usize>,
}

impl BucketStore {
    fn new(max_keys: Option<usize>) -> Self {
        Self {
            buckets: HashMap::new(),
            order: VecDeque::new(),
            next_seq: 0,
            max_keys,
        }
    }

    fn refill_and_deduct(
        &mut self,
        key: &str,
        requested: f64,
        now: f64,
        rate: f64,
        capacity: f64,
    ) -> RateLimitDecision {
        let track_lru = self.max_keys.is_some();
        let seq = if track_lru {
            self.next_seq = self.next_seq.wrapping_add(1);
            self.next_seq
        } else {
            0
        };

        if let Some(bucket) = self.buckets.get_mut(key) {
            let elapsed = (now - bucket.last_refill).max(0.0);
            if elapsed > 0.0 {
                bucket.tokens = (bucket.tokens + elapsed * rate).min(capacity);
                bucket.last_refill = now;
            }
            if self.max_keys.is_some() {
                bucket.seq = seq;
            }
            let decision = Self::decide(bucket, requested, rate);
            if let Some(limit) = self.max_keys {
                self.order.push_back((key.to_owned(), seq));
                self.compact_order_if_needed(limit);
            }
            return decision;
        }

        if let Some(limit) = self.max_keys {
            while self.buckets.len() >= limit {
                let Some((old_key, old_seq)) = self.order.pop_front() else {
                    break;
                };
                if self.buckets.get(&old_key).is_some_and(|b| b.seq == old_seq) {
                    self.buckets.remove(&old_key);
                }
            }
        }

        let mut bucket = Bucket {
            tokens: capacity,
            last_refill: now,
            seq,
        };
        let decision = Self::decide(&mut bucket, requested, rate);
        self.buckets.insert(key.to_owned(), bucket);
        if let Some(limit) = self.max_keys {
            self.order.push_back((key.to_owned(), seq));
            self.compact_order_if_needed(limit);
        }
        decision
    }

    fn compact_order_if_needed(&mut self, limit: usize) {
        if self.order.len() <= limit.saturating_mul(2).max(4) {
            return;
        }
        let buckets = &self.buckets;
        self.order
            .retain(|(k, s)| buckets.get(k).is_some_and(|b| b.seq == *s));
    }

    fn decide(bucket: &mut Bucket, requested: f64, rate: f64) -> RateLimitDecision {
        // Tolerate tiny IEEE-754 rounding error so sleeping the exact retry_after
        // never leaves a sub-ULP deficit that spins acquire(wait=true) forever.
        if bucket.tokens + requested * 1e-9 >= requested {
            bucket.tokens = (bucket.tokens - requested).max(0.0);
            RateLimitDecision {
                allowed: true,
                remaining: bucket.tokens,
                retry_after_seconds: 0.0,
            }
        } else {
            let deficit = (requested - bucket.tokens).max(0.0);
            RateLimitDecision {
                allowed: false,
                remaining: bucket.tokens,
                retry_after_seconds: deficit / rate,
            }
        }
    }
}

/// Thread-safe, LRU-bounded token-bucket rate limiter matching `spec/components/rate-limiter.md`.
pub struct TokenBucketRateLimiter {
    rate_per_second: f64,
    capacity: f64,
    name: String,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    store: Mutex<BucketStore>,
}

impl TokenBucketRateLimiter {
    pub fn new(
        rate_per_second: f64,
        capacity: f64,
        name: impl Into<String>,
        max_keys: Option<usize>,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        if !rate_per_second.is_finite() || rate_per_second <= 0.0 {
            return Err(
                ArgusError::configuration("rate_per_second must be a finite number > 0")
                    .with_detail("rate_per_second", json!(rate_per_second)),
            );
        }
        if !capacity.is_finite() || capacity <= 0.0 {
            return Err(
                ArgusError::configuration("capacity must be a finite number > 0")
                    .with_detail("capacity", json!(capacity)),
            );
        }
        if let Some(mk) = max_keys
            && mk < 1
        {
            return Err(ArgusError::configuration("max_keys must be >= 1 when set")
                .with_detail("max_keys", json!(mk)));
        }
        let raw_name = name.into();
        let final_name = if raw_name.is_empty() {
            "default".to_owned()
        } else {
            raw_name
        };

        Ok(Self {
            rate_per_second,
            capacity,
            name: final_name,
            clock: clock.unwrap_or_else(default_clock),
            metrics: metrics.unwrap_or_else(noop_metrics),
            store: Mutex::new(BucketStore::new(max_keys)),
        })
    }

    fn validate_key_and_tokens(&self, key: &str, tokens: f64) -> ArgusResult<()> {
        if key.is_empty() {
            return Err(ArgusError::configuration(
                "Rate limiter key must be non-empty",
            ));
        }
        if !tokens.is_finite() || tokens <= 0.0 {
            return Err(
                ArgusError::configuration("tokens must be a finite number > 0")
                    .with_detail("tokens", json!(tokens)),
            );
        }
        if tokens > self.capacity {
            return Err(ArgusError::configuration(
                "Requested tokens cannot exceed bucket capacity",
            )
            .with_detail("tokens", json!(tokens))
            .with_detail("capacity", json!(self.capacity)));
        }
        Ok(())
    }

    async fn sleep_wait(&self, seconds: f64, ctx: Option<&OperationContext>) -> ArgusResult<()> {
        match ctx {
            None => {
                self.clock.sleep(seconds).await;
                Ok(())
            }
            Some(c) => {
                tokio::select! {
                    biased;
                    () = c.wait_canceled() => c.check_active(&*self.clock),
                    () = self.clock.sleep(seconds) => c.check_active(&*self.clock),
                }
            }
        }
    }
    fn allow_sync(&self, key: &str, tokens: f64) -> ArgusResult<RateLimitDecision> {
        let resolved_key = if key.is_empty() { "" } else { key };
        self.validate_key_and_tokens(resolved_key, tokens)?;
        let now = self.clock.monotonic();
        let decision = {
            let mut store = self.store.lock();
            store.refill_and_deduct(
                resolved_key,
                tokens,
                now,
                self.rate_per_second,
                self.capacity,
            )
        };
        if decision.allowed {
            self.metrics.increment(
                "rate_limiter_allowed_total",
                1.0,
                Some(&[("limiter", self.name.as_str())]),
            );
        } else {
            self.metrics.increment(
                "rate_limiter_throttled_total",
                1.0,
                Some(&[("limiter", self.name.as_str())]),
            );
        }
        Ok(decision)
    }
}

#[async_trait]
impl RateLimiter for TokenBucketRateLimiter {
    async fn allow(&self, key: &str, tokens: f64) -> ArgusResult<RateLimitDecision> {
        self.allow_sync(key, tokens)
    }

    async fn acquire(
        &self,
        key: &str,
        tokens: f64,
        wait: bool,
        context: Option<OperationContext>,
    ) -> ArgusResult<RateLimitDecision> {
        let ctx = context.or_else(get_current_context);
        loop {
            if let Some(c) = &ctx {
                c.check_active(&*self.clock)?;
            }

            let decision = self.allow_sync(key, tokens)?;
            if decision.allowed {
                return Ok(decision);
            }
            if !wait {
                return Err(ArgusError::rate_limit(
                    format!("Rate limit exceeded for key {key:?}"),
                    decision.retry_after_seconds,
                )
                .with_detail("key", json!(key)));
            }

            if let Some(c) = &ctx
                && let Some(remaining) = c.remaining_seconds(&*self.clock)
                && decision.retry_after_seconds >= remaining
            {
                return Err(ArgusError::timeout(
                    "Operation deadline too short to wait for rate-limit refill",
                )
                .with_detail("key", json!(key))
                .with_detail("retry_after_seconds", json!(decision.retry_after_seconds))
                .with_detail("remaining_seconds", json!(remaining)));
            }

            self.sleep_wait(decision.retry_after_seconds, ctx.as_ref())
                .await?;
        }
    }
}
