from __future__ import annotations  #prevents circular imports, keeping fast fwd references 

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import Any

#writing the central registry of stable and machine readable error codes

class ErrorCode(StrEnum):
    UNKNOWN = "UNKNOWN" #act as fallback when no other code applies
    CONFIGURATION="CONFIGURATION" #for invalid settings or msing env values or weird deps
    TIMEOUT="TIMEOUT" #operation exceeded time limit 
    CANCELED="CANCELED" #task cancelled (either user or sys shutdown)
    BACKPRESSURE="BACKPRESSURE" #queue or worker pool is full, and the system is shedding load
    RATE_LIMIT="RATE_LIMIT" #request rejected due to rate limiting
    CIRCUIT_OPEN="CIRCUIT_OPEN" #circuit breaker is open, which means that requests are falling fast without calling unhealthy dep 
    RETRY_EXHAUSTED="RETRY_EXHAUSTED" #all attempts to retry failed
    CONFLICT="CONFLICT" #lock optimistically to prevent db serialisation failure, deadlock
    NOT_FOUND="NOT_FOUND" #requested resource not found
    IDEMPOTENCY_CONFLICT="IDEMPOTENCY_CONFLICT" #the same idempotency key was resused with different payload 
    EXTERNAL_DEPENDENCY="EXTERNAL_DEPENDENCY" #upstream/downstream dependency failed

#base exception class for entire library

class ArgusError(Exception):
    #default exception at a class level
    default_code: ErrorCode = ErrorCode.UNKNOWN
    #keep the retryability flag false by default, subclasses can flip it when safe to retry
    default_retryable: bool = False

    def __init__(
        self,
        message: str,
        *, #keyword-only arguments from here
        code: ErrorCode | None = None,
        retryable: bool | None = None,
        details: Mapping[str, Any] | None = None, 
    ) -> None:
        #storing the raw human message seperately from formatted str
        self.message = message
        #fallback to sub classess default_code if none provided 
        self.code = code if code is not None else self.default_code
        self.retryable = retryable if retryable is not None else self.default_retryable
        self.details: Mapping[str, Any] = MappingProxyType(dict(details) if details else {}) #here i copy the callers mapping and freeze it so later edits to their dict dont leak in
        #pass "[CODE] message" to execeptions so tracebacks and str(err) show code immediately
        super().__init__(f"[{self.code}] {self.message}")
    #the following function converts exceptions to plain json serialisable dict for structured logging in logging,py    
    def to_dict(self) -> dict[str, Any]:
        return {
            "error_code": str(self.code),
            "message": self.message,
            "retryable": self.retryable,
            "details": dict(self.details),
        }

#semantic base class for the failures which may succeed if retried after a delay
class TransientError(ArgusError):
    default_retryable = True

#semantic base class for failures where retrying is dangerouss like invalid input or cancellation
class PermanentError(ArgusError):
    default_retryable = False

#when startup settings or component args are invalid cuz retries wont fix bad config 
class ConfigurationError(PermanentError):
    default_code = ErrorCode.CONFIGURATION

#transient error class
class OperationTimeoutError(TransientError):
    default_code = ErrorCode.TIMEOUT

class OperationCanceledError(PermanentError):
    default_code = ErrorCode.CANCELED

#for when bounded Q, or worker pool refuses now work to prevent OOM/cascading failures
class BackpressureError(TransientError):
    default_code = ErrorCode.BACKPRESSURE

# raised by circuit_breaker.py when breaker is open and requests are falling fasttt
class CircuitOpenError(TransientError):
    default_code = ErrorCode.CIRCUIT_OPEN



    def __init__(
        self,
        message: str = "Circuit breaker is open",
        *,
        retry_after_seconds: float | None = None,
        #if we wanna accept additional structured details from the caller
        details: Mapping[str, Any] | None = None,
    ) -> None:
        #expose retry_after_seconds and details to the caller
        clamped_retry_after = max(0.0, retry_after_seconds) if retry_after_seconds is not None else None
        self.retry_after_seconds = clamped_retry_after
        merged = dict(details) if details else {}
        if clamped_retry_after is not None:
            merged.setdefault("retry_after_seconds", clamped_retry_after)
        super().__init__(message, details=merged)

#this function to be raised by retry.py after all attempts have failed
#subclasses PermanentError so any outer retry wrapper doesnt retry an exhausted loop
class RetryExhaustedError(PermanentError):
    default_code = ErrorCode.RETRY_EXHAUSTED

    def __init__(
        self,
        message: str,
        *,
        attempts: int,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        #expose attemp count as a typed attribure metrics
        self.attempts = attempts
        #copy details to attach count details 
        merged = dict(details) if details else {}
        merged.setdefault("attempts", attempts)
        super().__init__(message, details=merged)

# Raised on optimistic lock version mismatch, serialization failure (40001), or deadlock (40P01).
class ConflictError(TransientError):
    default_code = ErrorCode.CONFLICT

# Raised when a requested row or record does not exist; retrying will not materialize missing data.
class NotFoundError(PermanentError):
    default_code = ErrorCode.NOT_FOUND

# Raised when an idempotency key is reused with a different request payload hash.
class IdempotencyConflictError(PermanentError):
    default_code = ErrorCode.IDEMPOTENCY_CONFLICT

# Raised when an external dependency (Postgres, SMTP, HTTP) fails at our integration boundary.
class ExternalDependencyError(TransientError):
    default_code = ErrorCode.EXTERNAL_DEPENDENCY

_HTTP_STATUS_BY_CODE: Mapping[ErrorCode, int] = MappingProxyType(
    {
        ErrorCode.UNKNOWN: 500,
        ErrorCode.CONFIGURATION: 500,
        ErrorCode.NOT_FOUND: 404,
        ErrorCode.CANCELED: 499,
        ErrorCode.RETRY_EXHAUSTED: 503,
        ErrorCode.IDEMPOTENCY_CONFLICT: 409,
        ErrorCode.CONFLICT: 409,
        ErrorCode.RATE_LIMIT: 429,
        ErrorCode.BACKPRESSURE: 429,
        ErrorCode.CIRCUIT_OPEN: 503,
        ErrorCode.TIMEOUT: 504,
        ErrorCode.EXTERNAL_DEPENDENCY: 502,
    }
)


def http_status_for_error(error: ErrorCode | ArgusError) -> int:
    code = error.code if isinstance(error, ArgusError) else error
    return _HTTP_STATUS_BY_CODE.get(code, 500)


#explicit public API list to prevent accidental re exports
__all__ = [
    "ArgusError",
    "BackpressureError",
    "CircuitOpenError",
    "ConfigurationError",
    "ConflictError",
    "ErrorCode",
    "ExternalDependencyError",
    "IdempotencyConflictError",
    "NotFoundError",
    "OperationCanceledError",
    "OperationTimeoutError",
    "PermanentError",
    "RetryExhaustedError",
    "TransientError",
    "http_status_for_error",
]
