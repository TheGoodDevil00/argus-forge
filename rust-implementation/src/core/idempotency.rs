use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::errors::ArgusResult;

/// Lifecycle state of an idempotency record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IdempotencyStatus {
    InProgress,
    Completed,
}

impl IdempotencyStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InProgress => "IN_PROGRESS",
            Self::Completed => "COMPLETED",
        }
    }

    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "IN_PROGRESS" => Some(Self::InProgress),
            "COMPLETED" => Some(Self::Completed),
            _ => None,
        }
    }
}

/// Stored idempotency key record returned by in-memory and PostgreSQL stores.
#[derive(Debug, Clone)]
pub struct IdempotencyRecord {
    pub key: String,
    pub request_hash: String,
    pub status: IdempotencyStatus,
    pub response_payload: Option<Value>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Result of [`IdempotencyStore::try_acquire`].
#[derive(Debug, Clone)]
pub struct AcquireOutcome {
    pub acquired: bool,
    pub record: Option<IdempotencyRecord>,
}

/// Abstracts durable (PostgreSQL) or in-memory idempotency lock persistence.
#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    async fn try_acquire(
        &self,
        key: &str,
        request_hash: &str,
        ttl_seconds: f64,
    ) -> ArgusResult<AcquireOutcome>;

    async fn complete(
        &self,
        key: &str,
        request_hash: &str,
        response_payload: Value,
    ) -> ArgusResult<()>;

    async fn release(&self, key: &str, request_hash: &str) -> ArgusResult<()>;
}
