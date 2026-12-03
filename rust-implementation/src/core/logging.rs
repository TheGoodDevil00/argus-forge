use std::io::Write;
use std::sync::Arc;
use std::sync::mpsc::{self, SyncSender};
use std::thread::JoinHandle;

use parking_lot::Mutex;
use serde_json::{Map, Value};

use super::clock::{Clock, default_clock};
use super::context::get_current_context;
use super::errors::{ArgusError, ArgusResult};

/// Supported structured logging levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Debug = 10,
    Info = 20,
    Warning = 30,
    Error = 40,
    Critical = 50,
}

impl LogLevel {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warning => "WARNING",
            Self::Error => "ERROR",
            Self::Critical => "CRITICAL",
        }
    }

    pub fn parse(raw: &str) -> ArgusResult<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "DEBUG" => Ok(Self::Debug),
            "INFO" => Ok(Self::Info),
            "WARNING" | "WARN" => Ok(Self::Warning),
            "ERROR" => Ok(Self::Error),
            "CRITICAL" => Ok(Self::Critical),
            _ => Err(ArgusError::configuration(format!(
                "Unsupported log_level: {raw:?}"
            ))),
        }
    }
}

/// Configuration for [`JsonLogger`] and [`AsyncJsonLogger`].
#[derive(Clone)]
pub struct LoggerConfig {
    pub level: LogLevel,
    pub logger_name: String,
    pub service_name: String,
    pub environment: String,
    pub clock: Arc<dyn Clock>,
}

impl Default for LoggerConfig {
    fn default() -> Self {
        Self {
            level: LogLevel::Info,
            logger_name: "argus_forge".to_owned(),
            service_name: "argus-forge".to_owned(),
            environment: "development".to_owned(),
            clock: default_clock(),
        }
    }
}

/// Formats a compact UTF-8 single-line JSON log record conforming to
/// `spec/components/errors-and-telemetry.md`.
#[must_use]
pub fn format_json_log_line(
    config: &LoggerConfig,
    level: LogLevel,
    message: &str,
    fields: Option<&Map<String, Value>>,
    error: Option<&ArgusError>,
    explicit_correlation_id: Option<&str>,
) -> String {
    let mut payload = Map::new();
    payload.insert(
        "timestamp".to_owned(),
        Value::String(config.clock.utc_now().to_rfc3339()),
    );
    payload.insert("level".to_owned(), Value::String(level.as_str().to_owned()));
    payload.insert(
        "logger".to_owned(),
        Value::String(config.logger_name.clone()),
    );
    payload.insert(
        "service".to_owned(),
        Value::String(config.service_name.clone()),
    );
    payload.insert(
        "environment".to_owned(),
        Value::String(config.environment.clone()),
    );
    payload.insert("message".to_owned(), Value::String(message.to_owned()));

    let corr_id = explicit_correlation_id
        .map(str::to_owned)
        .or_else(|| get_current_context().map(|c| c.correlation_id));
    if let Some(cid) = corr_id {
        payload.insert("correlation_id".to_owned(), Value::String(cid));
    }

    if let Some(extra) = fields
        && !extra.is_empty()
    {
        payload.insert("fields".to_owned(), Value::Object(extra.clone()));
    }

    if let Some(err) = error {
        let mut err_obj = Map::new();
        err_obj.insert("type".to_owned(), Value::String("ArgusError".to_owned()));
        err_obj.insert("traceback".to_owned(), Value::String(err.to_string()));
        if let Value::Object(mut structured) = err.to_json_value() {
            err_obj.append(&mut structured);
        }
        payload.insert("error".to_owned(), Value::Object(err_obj));
    }

    serde_json::to_string(&Value::Object(payload)).unwrap_or_else(|_| {
        "{\"level\":\"ERROR\",\"message\":\"failed to serialize log record\"}".to_owned()
    })
}

/// Thread-safe synchronous compact JSON logger writing to any `Write + Send` sink.
pub struct JsonLogger {
    config: LoggerConfig,
    writer: Mutex<Box<dyn Write + Send>>,
}

impl JsonLogger {
    /// Creates a logger writing to `stdout`.
    #[must_use]
    pub fn stdout(config: LoggerConfig) -> Self {
        Self::with_writer(config, Box::new(std::io::stdout()))
    }

    /// Creates a logger writing to a custom writer (useful in tests).
    #[must_use]
    pub fn with_writer(config: LoggerConfig, writer: Box<dyn Write + Send>) -> Self {
        Self {
            config,
            writer: Mutex::new(writer),
        }
    }

    pub fn log(
        &self,
        level: LogLevel,
        message: &str,
        fields: Option<&Map<String, Value>>,
        error: Option<&ArgusError>,
    ) {
        if level < self.config.level {
            return;
        }
        let line = format_json_log_line(&self.config, level, message, fields, error, None);
        let mut guard = self.writer.lock();
        let _ = writeln!(guard, "{line}");
    }

    pub fn info(&self, message: &str, fields: Option<&Map<String, Value>>) {
        self.log(LogLevel::Info, message, fields, None);
    }

    pub fn warn(&self, message: &str, fields: Option<&Map<String, Value>>) {
        self.log(LogLevel::Warning, message, fields, None);
    }

    pub fn error(
        &self,
        message: &str,
        fields: Option<&Map<String, Value>>,
        err: Option<&ArgusError>,
    ) {
        self.log(LogLevel::Error, message, fields, err);
    }
}

/// Non-blocking bounded background-thread JSON logger that captures `correlation_id` on the
/// caller's async task before offloading I/O.
pub struct AsyncJsonLogger {
    config: LoggerConfig,
    sender: Option<SyncSender<String>>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl AsyncJsonLogger {
    /// Starts a bounded background logging worker (default queue capacity `10_000` when `0`).
    #[must_use]
    pub fn start(
        config: LoggerConfig,
        mut writer: Box<dyn Write + Send>,
        max_queue_size: usize,
    ) -> Self {
        let cap = if max_queue_size == 0 {
            10_000
        } else {
            max_queue_size
        };
        let (tx, rx) = mpsc::sync_channel::<String>(cap);
        let handle = std::thread::Builder::new()
            .name("argus-json-logger".to_owned())
            .spawn(move || {
                while let Ok(line) = rx.recv() {
                    let _ = writeln!(writer, "{line}");
                }
                let _ = writer.flush();
            })
            .ok();

        Self {
            config,
            sender: Some(tx),
            handle: Mutex::new(handle),
        }
    }

    pub fn log(
        &self,
        level: LogLevel,
        message: &str,
        fields: Option<&Map<String, Value>>,
        error: Option<&ArgusError>,
    ) {
        if level < self.config.level {
            return;
        }
        let line = format_json_log_line(&self.config, level, message, fields, error, None);
        if let Some(tx) = &self.sender {
            let _ = tx.try_send(line);
        }
    }

    /// Flushes remaining queued log records and joins the background thread.
    pub fn stop(&mut self) {
        self.sender.take();
        if let Some(h) = self.handle.lock().take() {
            let _ = h.join();
        }
    }
}

impl Drop for AsyncJsonLogger {
    fn drop(&mut self) {
        self.stop();
    }
}
