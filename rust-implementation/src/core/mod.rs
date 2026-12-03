pub mod clock;
pub mod context;
pub mod errors;
pub mod idempotency;
pub mod lifecycle;
pub mod logging;
pub mod metrics;
pub mod settings;

pub use clock::{Clock, SystemClock, default_clock};
pub use context::{OperationContext, get_current_context, use_context};
pub use errors::{ArgusError, ArgusResult, ErrorCode, http_status_for_code, http_status_for_error};
pub use idempotency::{AcquireOutcome, IdempotencyRecord, IdempotencyStatus, IdempotencyStore};
pub use lifecycle::{HealthReport, HealthStatus, Lifecycle, LifecycleManager};
pub use logging::{AsyncJsonLogger, JsonLogger, LogLevel, LoggerConfig};
pub use metrics::{Metrics, NoopMetrics, Tags, measure_duration, noop_metrics};
pub use settings::{CoreSettings, EnvReader, SecretStr};
