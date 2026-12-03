use std::collections::HashMap;
use std::fmt;

use serde_json::json;

use super::errors::{ArgusError, ArgusResult};
use super::logging::LogLevel;

/// Masked string wrapper preventing accidental secret leakage in `Debug` or `Display`.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct SecretStr {
    value: String,
}

impl SecretStr {
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
        }
    }

    /// Explicitly exposes the underlying secret value.
    #[must_use]
    pub fn secret_value(&self) -> &str {
        &self.value
    }

    /// Returns `true` if the secret is non-empty.
    #[must_use]
    pub fn is_set(&self) -> bool {
        !self.value.is_empty()
    }
}

impl fmt::Debug for SecretStr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretStr('***')")
    }
}

impl fmt::Display for SecretStr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

/// Strictly typed environment variable reader with shared prefix normalization.
#[derive(Debug, Clone)]
pub struct EnvReader {
    env: Option<HashMap<String, String>>,
    prefix: String,
}

impl EnvReader {
    /// Creates an [`EnvReader`] backed by `std::env::vars()` when `env` is `None`.
    #[must_use]
    pub fn new(env: Option<HashMap<String, String>>, prefix: Option<&str>) -> Self {
        Self {
            env,
            prefix: prefix.unwrap_or("ARGUS_").to_owned(),
        }
    }

    #[must_use]
    pub fn key(&self, name: &str) -> String {
        format!("{}{}", self.prefix, name.to_ascii_uppercase())
    }

    fn raw(&self, name: &str) -> Option<String> {
        let full_key = self.key(name);
        let val = match &self.env {
            Some(map) => map.get(&full_key).cloned(),
            None => std::env::var(&full_key).ok(),
        };
        val.and_then(|s| {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_owned())
            }
        })
    }

    pub fn require_str(&self, name: &str) -> ArgusResult<String> {
        let full_key = self.key(name);
        self.raw(name).ok_or_else(|| {
            ArgusError::configuration(format!("Missing required environment variable: {full_key}"))
                .with_detail("env_var", json!(full_key))
        })
    }

    #[must_use]
    pub fn get_str(&self, name: &str, default: &str) -> String {
        self.raw(name).unwrap_or_else(|| default.to_owned())
    }

    pub fn get_int(&self, name: &str, default: i64, min_value: Option<i64>) -> ArgusResult<i64> {
        let full_key = self.key(name);
        let value = match self.raw(name) {
            None => default,
            Some(raw) => raw.parse::<i64>().map_err(|_| {
                ArgusError::configuration(format!("Invalid integer for {full_key}"))
                    .with_detail("env_var", json!(full_key))
                    .with_detail("value", json!(raw))
            })?,
        };
        if let Some(min) = min_value
            && value < min
        {
            return Err(
                ArgusError::configuration(format!("{full_key} must be >= {min}"))
                    .with_detail("env_var", json!(full_key))
                    .with_detail("value", json!(value))
                    .with_detail("min_value", json!(min)),
            );
        }
        Ok(value)
    }

    pub fn get_float(&self, name: &str, default: f64, min_value: Option<f64>) -> ArgusResult<f64> {
        let full_key = self.key(name);
        let raw_opt = self.raw(name);
        let value = match raw_opt.as_deref() {
            None => default,
            Some(raw) => raw.parse::<f64>().map_err(|_| {
                ArgusError::configuration(format!("Invalid float for {full_key}"))
                    .with_detail("env_var", json!(full_key))
                    .with_detail("value", json!(raw))
            })?,
        };
        if !value.is_finite() {
            return Err(
                ArgusError::configuration(format!("{full_key} must be a finite float"))
                    .with_detail("env_var", json!(full_key))
                    .with_detail("value", json!(raw_opt)),
            );
        }
        if let Some(min) = min_value
            && value < min
        {
            return Err(
                ArgusError::configuration(format!("{full_key} must be >= {min}"))
                    .with_detail("env_var", json!(full_key))
                    .with_detail("value", json!(value))
                    .with_detail("min_value", json!(min)),
            );
        }
        Ok(value)
    }

    pub fn get_bool(&self, name: &str, default: bool) -> ArgusResult<bool> {
        let full_key = self.key(name);
        match self.raw(name) {
            None => Ok(default),
            Some(raw) => match raw.to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => Ok(true),
                "0" | "false" | "no" | "off" => Ok(false),
                _ => Err(
                    ArgusError::configuration(format!("Invalid boolean for {full_key}"))
                        .with_detail("env_var", json!(full_key))
                        .with_detail("value", json!(raw)),
                ),
            },
        }
    }

    pub fn get_optional_bool(&self, name: &str) -> ArgusResult<Option<bool>> {
        if self.raw(name).is_none() {
            return Ok(None);
        }
        self.get_bool(name, false).map(Some)
    }

    pub fn require_secret(&self, name: &str) -> ArgusResult<SecretStr> {
        Ok(SecretStr::new(self.require_str(name)?))
    }

    #[must_use]
    pub fn get_secret(&self, name: &str, default: &str) -> SecretStr {
        SecretStr::new(self.get_str(name, default))
    }
}

/// Core service metadata and baseline operational timeout settings.
#[derive(Debug, Clone, PartialEq)]
pub struct CoreSettings {
    pub service_name: String,
    pub environment: String,
    pub log_level: String,
    pub default_timeout_seconds: f64,
}

impl Default for CoreSettings {
    fn default() -> Self {
        Self {
            service_name: "argus-forge".to_owned(),
            environment: "development".to_owned(),
            log_level: "INFO".to_owned(),
            default_timeout_seconds: 30.0,
        }
    }
}

impl CoreSettings {
    /// Validates and normalizes `CoreSettings`.
    pub fn validate(&mut self) -> ArgusResult<()> {
        let level = LogLevel::parse(&self.log_level)?;
        self.log_level = level.as_str().to_owned();
        if !self.default_timeout_seconds.is_finite() || self.default_timeout_seconds <= 0.0 {
            return Err(ArgusError::configuration(
                "default_timeout_seconds must be a finite number > 0",
            )
            .with_detail(
                "default_timeout_seconds",
                json!(self.default_timeout_seconds),
            ));
        }
        Ok(())
    }

    /// Loads and validates `CoreSettings` from environment variables (default prefix `ARGUS_`).
    pub fn from_env(
        env: Option<HashMap<String, String>>,
        prefix: Option<&str>,
    ) -> ArgusResult<Self> {
        let reader = EnvReader::new(env, prefix);
        let mut settings = Self {
            service_name: reader.get_str("SERVICE_NAME", "argus-forge"),
            environment: reader.get_str("ENVIRONMENT", "development"),
            log_level: reader.get_str("LOG_LEVEL", "INFO"),
            default_timeout_seconds: reader.get_float(
                "DEFAULT_TIMEOUT_SECONDS",
                30.0,
                Some(0.001),
            )?,
        };
        settings.validate()?;
        Ok(settings)
    }
}
