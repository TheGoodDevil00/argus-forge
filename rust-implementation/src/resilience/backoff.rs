use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::json;

use crate::core::errors::{ArgusError, ArgusResult};

fn validate_positive_finite(value: f64, name: &str) -> ArgusResult<()> {
    if !value.is_finite() || value <= 0.0 {
        return Err(
            ArgusError::configuration(format!("{name} must be a finite number > 0"))
                .with_detail(name, json!(value)),
        );
    }
    Ok(())
}

fn validate_attempt(attempt: usize) -> ArgusResult<()> {
    if attempt < 1 {
        return Err(ArgusError::configuration("attempt must be >= 1")
            .with_detail("attempt", json!(attempt)));
    }
    Ok(())
}

/// Strategy for computing 1-indexed retry backoff delays in seconds.
pub trait BackoffStrategy: Send + Sync {
    fn next_delay(&self, attempt: usize, prev_delay: Option<f64>) -> ArgusResult<f64>;
}

/// Constant retry delay strategy.
#[derive(Debug, Clone, Copy)]
pub struct FixedBackoff {
    pub delay_seconds: f64,
}

impl FixedBackoff {
    pub fn new(delay_seconds: f64) -> ArgusResult<Self> {
        if !delay_seconds.is_finite() || delay_seconds < 0.0 {
            return Err(
                ArgusError::configuration("delay_seconds must be a finite number >= 0")
                    .with_detail("delay_seconds", json!(delay_seconds)),
            );
        }
        Ok(Self { delay_seconds })
    }
}

impl BackoffStrategy for FixedBackoff {
    fn next_delay(&self, attempt: usize, _prev_delay: Option<f64>) -> ArgusResult<f64> {
        validate_attempt(attempt)?;
        Ok(self.delay_seconds)
    }
}

/// Exponential backoff with optional AWS Full Jitter (`[0, capped]`).
#[derive(Debug)]
pub struct ExponentialBackoff {
    pub base_seconds: f64,
    pub max_seconds: f64,
    pub multiplier: f64,
    pub jitter: bool,
    rng: Option<Mutex<StdRng>>,
}

impl ExponentialBackoff {
    pub fn new(
        base_seconds: f64,
        max_seconds: f64,
        multiplier: f64,
        jitter: bool,
        seed: Option<u64>,
    ) -> ArgusResult<Self> {
        validate_positive_finite(base_seconds, "base_seconds")?;
        validate_positive_finite(max_seconds, "max_seconds")?;
        if max_seconds < base_seconds {
            return Err(
                ArgusError::configuration("max_seconds must be >= base_seconds")
                    .with_detail("base_seconds", json!(base_seconds))
                    .with_detail("max_seconds", json!(max_seconds)),
            );
        }
        if !multiplier.is_finite() || multiplier < 1.0 {
            return Err(ArgusError::configuration("multiplier must be >= 1")
                .with_detail("multiplier", json!(multiplier)));
        }
        Ok(Self {
            base_seconds,
            max_seconds,
            multiplier,
            jitter,
            rng: seed.map(|s| Mutex::new(StdRng::seed_from_u64(s))),
        })
    }

    pub fn with_defaults() -> Self {
        Self {
            base_seconds: 0.1,
            max_seconds: 30.0,
            multiplier: 2.0,
            jitter: true,
            rng: None,
        }
    }
}

impl BackoffStrategy for ExponentialBackoff {
    fn next_delay(&self, attempt: usize, _prev_delay: Option<f64>) -> ArgusResult<f64> {
        validate_attempt(attempt)?;
        let exp = (attempt - 1).min(i32::MAX as usize) as i32;
        let raw = self.base_seconds * self.multiplier.powi(exp);
        let capped = if raw.is_finite() {
            raw.min(self.max_seconds)
        } else {
            self.max_seconds
        };
        if !self.jitter || capped <= 0.0 {
            return Ok(capped);
        }
        let sample = match &self.rng {
            Some(rng) => rng.lock().random_range(0.0..=capped),
            None => rand::rng().random_range(0.0..=capped),
        };
        Ok(sample)
    }
}

/// AWS Decorrelated Jitter backoff: `uniform(base, min(max, prev * 3.0))`.
#[derive(Debug)]
pub struct DecorrelatedJitterBackoff {
    pub base_seconds: f64,
    pub max_seconds: f64,
    rng: Option<Mutex<StdRng>>,
}

impl DecorrelatedJitterBackoff {
    pub fn new(base_seconds: f64, max_seconds: f64, seed: Option<u64>) -> ArgusResult<Self> {
        validate_positive_finite(base_seconds, "base_seconds")?;
        validate_positive_finite(max_seconds, "max_seconds")?;
        if max_seconds < base_seconds {
            return Err(
                ArgusError::configuration("max_seconds must be >= base_seconds")
                    .with_detail("base_seconds", json!(base_seconds))
                    .with_detail("max_seconds", json!(max_seconds)),
            );
        }
        Ok(Self {
            base_seconds,
            max_seconds,
            rng: seed.map(|s| Mutex::new(StdRng::seed_from_u64(s))),
        })
    }
}

impl BackoffStrategy for DecorrelatedJitterBackoff {
    fn next_delay(&self, attempt: usize, prev_delay: Option<f64>) -> ArgusResult<f64> {
        validate_attempt(attempt)?;
        let previous = match prev_delay {
            Some(p) => p.max(self.base_seconds),
            None => self.base_seconds,
        };
        let upper = (previous * 3.0).min(self.max_seconds);
        if upper <= self.base_seconds {
            return Ok(self.base_seconds);
        }
        let sample = match &self.rng {
            Some(rng) => rng.lock().random_range(self.base_seconds..=upper),
            None => rand::rng().random_range(self.base_seconds..=upper),
        };
        Ok(sample)
    }
}
