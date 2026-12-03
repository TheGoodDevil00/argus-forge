use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Stable, machine-readable error taxonomy defined by `spec/components/errors-and-telemetry.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    Unknown,
    Configuration,
    Timeout,
    Canceled,
    Backpressure,
    RateLimit,
    CircuitOpen,
    RetryExhausted,
    Conflict,
    NotFound,
    IdempotencyConflict,
    ExternalDependency,
}

impl ErrorCode {
    /// Returns the canonical uppercase string representation of the error code.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "UNKNOWN",
            Self::Configuration => "CONFIGURATION",
            Self::Timeout => "TIMEOUT",
            Self::Canceled => "CANCELED",
            Self::Backpressure => "BACKPRESSURE",
            Self::RateLimit => "RATE_LIMIT",
            Self::CircuitOpen => "CIRCUIT_OPEN",
            Self::RetryExhausted => "RETRY_EXHAUSTED",
            Self::Conflict => "CONFLICT",
            Self::NotFound => "NOT_FOUND",
            Self::IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
            Self::ExternalDependency => "EXTERNAL_DEPENDENCY",
        }
    }

    /// Parses an error code from its canonical string name.
    pub fn parse(raw: &str) -> Result<Self, ArgusError> {
        match raw {
            "UNKNOWN" => Ok(Self::Unknown),
            "CONFIGURATION" => Ok(Self::Configuration),
            "TIMEOUT" => Ok(Self::Timeout),
            "CANCELED" => Ok(Self::Canceled),
            "BACKPRESSURE" => Ok(Self::Backpressure),
            "RATE_LIMIT" => Ok(Self::RateLimit),
            "CIRCUIT_OPEN" => Ok(Self::CircuitOpen),
            "RETRY_EXHAUSTED" => Ok(Self::RetryExhausted),
            "CONFLICT" => Ok(Self::Conflict),
            "NOT_FOUND" => Ok(Self::NotFound),
            "IDEMPOTENCY_CONFLICT" => Ok(Self::IdempotencyConflict),
            "EXTERNAL_DEPENDENCY" => Ok(Self::ExternalDependency),
            _ => Err(ArgusError::configuration(format!(
                "Unsupported error code: {raw:?}"
            ))),
        }
    }

    /// Returns whether errors with this code are retryable by default.
    #[must_use]
    pub const fn default_retryable(self) -> bool {
        match self {
            Self::Unknown
            | Self::Configuration
            | Self::Canceled
            | Self::RetryExhausted
            | Self::NotFound
            | Self::IdempotencyConflict => false,
            Self::Timeout
            | Self::Backpressure
            | Self::RateLimit
            | Self::CircuitOpen
            | Self::Conflict
            | Self::ExternalDependency => true,
        }
    }

    /// Returns the recommended HTTP status code for this error code.
    #[must_use]
    pub const fn http_status(self) -> u16 {
        match self {
            Self::Unknown | Self::Configuration => 500,
            Self::NotFound => 404,
            Self::Canceled => 499,
            Self::RetryExhausted | Self::CircuitOpen => 503,
            Self::IdempotencyConflict | Self::Conflict => 409,
            Self::RateLimit | Self::Backpressure => 429,
            Self::Timeout => 504,
            Self::ExternalDependency => 502,
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Maps an [`ErrorCode`] to its canonical HTTP status code.
#[must_use]
pub const fn http_status_for_code(code: ErrorCode) -> u16 {
    code.http_status()
}

/// Maps an [`ArgusError`] to its canonical HTTP status code.
#[must_use]
pub const fn http_status_for_error(error: &ArgusError) -> u16 {
    error.code.http_status()
}

/// Structured error carried across all Argus Forge boundaries.
#[derive(Debug, Clone)]
pub struct ArgusError {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    pub details: BTreeMap<String, Value>,
    source: Option<Arc<dyn std::error::Error + Send + Sync>>,
}

pub type ArgusResult<T> = Result<T, ArgusError>;

impl ArgusError {
    /// Creates a new [`ArgusError`] using `code.default_retryable()`.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: code.default_retryable(),
            details: BTreeMap::new(),
            source: None,
        }
    }

    /// Overrides the retryability flag.
    #[must_use]
    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    /// Inserts a single structured detail entry.
    #[must_use]
    pub fn with_detail(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.details.insert(key.into(), value.into());
        self
    }

    /// Merges multiple structured detail entries.
    #[must_use]
    pub fn with_details(mut self, details: impl IntoIterator<Item = (String, Value)>) -> Self {
        self.details.extend(details);
        self
    }

    /// Attaches an underlying source error for cause chaining.
    #[must_use]
    pub fn with_source<E>(mut self, source: E) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        self.source = Some(Arc::new(source));
        self
    }

    /// Attaches a pre-boxed `Arc` error source.
    #[must_use]
    pub fn with_arc_source(mut self, source: Arc<dyn std::error::Error + Send + Sync>) -> Self {
        self.source = Some(source);
        self
    }

    /// Returns the recommended HTTP status code for this error.
    #[must_use]
    pub const fn http_status(&self) -> u16 {
        self.code.http_status()
    }

    /// Serializes this error into the canonical JSON payload:
    /// `{"error_code": ..., "message": ..., "retryable": ..., "details": {...}}`.
    #[must_use]
    pub fn to_json_value(&self) -> Value {
        let mut details_map = Map::new();
        for (k, v) in &self.details {
            details_map.insert(k.clone(), v.clone());
        }
        let mut root = Map::new();
        root.insert(
            "error_code".to_owned(),
            Value::String(self.code.as_str().to_owned()),
        );
        root.insert("message".to_owned(), Value::String(self.message.clone()));
        root.insert("retryable".to_owned(), Value::Bool(self.retryable));
        root.insert("details".to_owned(), Value::Object(details_map));
        Value::Object(root)
    }

    #[must_use]
    pub fn unknown(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unknown, message)
    }

    #[must_use]
    pub fn configuration(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Configuration, message)
    }

    #[must_use]
    pub fn timeout(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Timeout, message)
    }

    #[must_use]
    pub fn canceled(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Canceled, message)
    }

    #[must_use]
    pub fn backpressure(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Backpressure, message)
    }

    #[must_use]
    pub fn rate_limit(message: impl Into<String>, retry_after_seconds: f64) -> Self {
        let clamped = if retry_after_seconds.is_finite() {
            retry_after_seconds.max(0.0)
        } else {
            0.0
        };
        Self::new(ErrorCode::RateLimit, message)
            .with_detail("retry_after_seconds", serde_json::json!(clamped))
    }

    #[must_use]
    pub fn circuit_open(message: impl Into<String>, retry_after_seconds: Option<f64>) -> Self {
        let mut err = Self::new(ErrorCode::CircuitOpen, message);
        if let Some(ra) = retry_after_seconds {
            let clamped = if ra.is_finite() { ra.max(0.0) } else { 0.0 };
            err = err.with_detail("retry_after_seconds", serde_json::json!(clamped));
        }
        err
    }

    #[must_use]
    pub fn retry_exhausted(message: impl Into<String>, attempts: usize) -> Self {
        Self::new(ErrorCode::RetryExhausted, message)
            .with_detail("attempts", serde_json::json!(attempts))
    }

    #[must_use]
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message)
    }

    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    #[must_use]
    pub fn idempotency_conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::IdempotencyConflict, message)
    }

    #[must_use]
    pub fn external_dependency(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ExternalDependency, message)
    }
}

impl fmt::Display for ArgusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for ArgusError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}
