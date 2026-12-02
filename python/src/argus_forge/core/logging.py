from __future__ import annotations

import json
import logging
import sys
from typing import Any, TextIO

from .clock import DEFAULT_CLOCK, Clock
from .context import get_current_context
from .errors import ArgusError

_RESERVED_RECORD_ATTRS: frozenset[str] = frozenset(logging.LogRecord("",0,"",0,"",(), None).__dict__.keys()) | {"message","asctime"}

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
        #attach correlation_id only when an OperationContext is active so startup and shutdown logs remain clean
        ctx = get_current_context()
        if ctx is not None:
            payload["correlation_id"] = ctx.correlation_id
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
        return json.dumps(payload, default=str, separators=(",",":"))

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
    #clear existing handlers so repeated config calls never dupe every log line
    logger.handlers.clear()
    handler = logging.StreamHandler(sys.stdout if stream is None else stream)
    handler.setFormatter(
        JsonFormatter(
            service_name=service_name,
            environment=environment,
            clock=clock,
        )
    )
    logger.addHandler(handler)
    #prevent double logging into root logger when application also configures root handlers.
    logger.propagate = False
    return logger

def get_logger(name: str) -> logging.Logger:
    if name == "argus_forge" or name.startswith("argus_forge."):
        return logging.getLogger(name)
    return logging.getLogger(f"argus_forge.{name}")

__all__ = [
    "JsonFormatter",
    "configure_logging",
    "get_logger",
]