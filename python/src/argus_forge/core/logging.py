from __future__ import annotations

import json
import logging
import queue
import sys
from logging.handlers import QueueHandler, QueueListener
from typing import Any, TextIO

from .clock import DEFAULT_CLOCK, Clock
from .context import get_current_context
from .errors import ArgusError

_RESERVED_RECORD_ATTRS: frozenset[str] = (
    frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys())
    | {"message", "asctime", "correlation_id"}
)


class CorrelationFilter(logging.Filter):
    # Captures correlation_id on the emitting coroutine's thread BEFORE QueueHandler offloads I/O.
    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "correlation_id"):
            ctx = get_current_context()
            if ctx is not None:
                record.correlation_id = ctx.correlation_id
        return True


class JsonFormatter(logging.Formatter):
    def __init__(
        self,
        *,
        service_name: str = "argus-forge",
        environment: str = "development",
        clock: Clock = DEFAULT_CLOCK,
    ) -> None:
        super().__init__()
        self._service_name = service_name
        self._environment = environment
        self._clock = clock

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            #utc timestamp to avoid timezone messess
            "timestamp": self._clock.utc_now().isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "service": self._service_name,
            "environment": self._environment,
            "message": record.getMessage(),
        }
        # Read correlation_id captured by CorrelationFilter first, falling back to active ContextVar.
        correlation_id = getattr(record, "correlation_id", None)
        if correlation_id is None:
            ctx = get_current_context()
            if ctx is not None:
                correlation_id = ctx.correlation_id
        if correlation_id is not None:
            payload["correlation_id"] = correlation_id
        #extract caller extra={...} keys while ignoreing private LogRecord internals
        extra_fields = {
            key: value
            for key, value in record.__dict__.items()
            if key not in _RESERVED_RECORD_ATTRS and not key.startswith("_")
        }
        if extra_fields:
            payload["fields"] = extra_fields
        if record.exc_info and record.exc_info[1] is not None:
            exc = record.exc_info[1]
            error_payload: dict[str, Any] = {
                "type": type(exc).__name__,
                "traceback": self.formatException(record.exc_info),
            }
            #merge structured error_code, retyable and details when failure is an ArgusError
            if isinstance(exc, ArgusError):
                error_payload.update(exc.to_dict())
            payload["error"] = error_payload

        #compact seperators cut the log payload size, default=str ensures unserialisable object never crashes logging
        return json.dumps(payload, default=str, separators=(",", ":"))


def configure_logging(
    *,
    level: str = "INFO",
    service_name: str = "argus-forge",
    environment: str = "development",
    stream: TextIO | None = None,
    clock: Clock = DEFAULT_CLOCK,
    logger_name: str = "argus_forge",
) -> logging.Logger:
    logger = logging.getLogger(logger_name)
    logger.setLevel(level.upper())
    #clear existing handlers/filters so repeated config calls never dupe every log line
    logger.handlers.clear()
    logger.filters.clear()
    handler = logging.StreamHandler(sys.stdout if stream is None else stream)
    handler.setFormatter(
        JsonFormatter(
            service_name=service_name,
            environment=environment,
            clock=clock,
        )
    )
    logger.addFilter(CorrelationFilter())
    logger.addHandler(handler)
    #prevent double logging into root logger when application also configures root handlers.
    logger.propagate = False
    return logger


def configure_async_logging(
    *,
    level: str = "INFO",
    service_name: str = "argus-forge",
    environment: str = "development",
    stream: TextIO | None = None,
    clock: Clock = DEFAULT_CLOCK,
    logger_name: str = "argus_forge",
    max_queue_size: int = 10_000,
) -> tuple[logging.Logger, QueueListener]:
    # Offloads blocking stdout/file writes to a dedicated background thread without losing correlation_id.
    logger = logging.getLogger(logger_name)
    logger.setLevel(level.upper())
    logger.handlers.clear()
    logger.filters.clear()

    log_queue: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=max_queue_size)
    stream_handler = logging.StreamHandler(sys.stdout if stream is None else stream)
    stream_handler.setFormatter(
        JsonFormatter(service_name=service_name, environment=environment, clock=clock)
    )
    listener = QueueListener(log_queue, stream_handler, respect_handler_level=True)
    logger.addFilter(CorrelationFilter())
    logger.addHandler(QueueHandler(log_queue))
    logger.propagate = False
    listener.start()
    return logger, listener


def get_logger(name: str) -> logging.Logger:
    if name == "argus_forge" or name.startswith("argus_forge."):
        return logging.getLogger(name)
    return logging.getLogger(f"argus_forge.{name}")


__all__ = [
    "CorrelationFilter",
    "JsonFormatter",
    "configure_async_logging",
    "configure_logging",
    "get_logger",
]
