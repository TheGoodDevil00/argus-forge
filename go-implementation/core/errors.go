package core

import (
	"errors"
	"fmt"
	"maps"
)

// ErrorCode represents a stable, machine-readable Argus Forge error code.
type ErrorCode string

const (
	CodeUnknown             ErrorCode = "UNKNOWN"
	CodeConfiguration       ErrorCode = "CONFIGURATION"
	CodeTimeout             ErrorCode = "TIMEOUT"
	CodeCanceled            ErrorCode = "CANCELED"
	CodeBackpressure        ErrorCode = "BACKPRESSURE"
	CodeRateLimit           ErrorCode = "RATE_LIMIT"
	CodeCircuitOpen         ErrorCode = "CIRCUIT_OPEN"
	CodeRetryExhausted      ErrorCode = "RETRY_EXHAUSTED"
	CodeConflict            ErrorCode = "CONFLICT"
	CodeNotFound            ErrorCode = "NOT_FOUND"
	CodeIdempotencyConflict ErrorCode = "IDEMPOTENCY_CONFLICT"
	CodeExternalDependency  ErrorCode = "EXTERNAL_DEPENDENCY"
)

// AllErrorCodes returns every canonical ErrorCode defined by the specification.
func AllErrorCodes() []ErrorCode {
	return []ErrorCode{
		CodeUnknown,
		CodeConfiguration,
		CodeTimeout,
		CodeCanceled,
		CodeBackpressure,
		CodeRateLimit,
		CodeCircuitOpen,
		CodeRetryExhausted,
		CodeConflict,
		CodeNotFound,
		CodeIdempotencyConflict,
		CodeExternalDependency,
	}
}

var defaultRetryableByCode = map[ErrorCode]bool{
	CodeUnknown:             false,
	CodeConfiguration:       false,
	CodeTimeout:             true,
	CodeCanceled:            false,
	CodeBackpressure:        true,
	CodeRateLimit:           true,
	CodeCircuitOpen:         true,
	CodeRetryExhausted:      false,
	CodeConflict:            true,
	CodeNotFound:            false,
	CodeIdempotencyConflict: false,
	CodeExternalDependency:  true,
}

var httpStatusByCode = map[ErrorCode]int{
	CodeUnknown:             500,
	CodeConfiguration:       500,
	CodeNotFound:            404,
	CodeCanceled:            499,
	CodeRetryExhausted:      503,
	CodeIdempotencyConflict: 409,
	CodeConflict:            409,
	CodeRateLimit:           429,
	CodeBackpressure:        429,
	CodeCircuitOpen:         503,
	CodeTimeout:             504,
	CodeExternalDependency:  502,
}

// DefaultRetryable reports the canonical default retryability for an ErrorCode.
func DefaultRetryable(code ErrorCode) bool {
	return defaultRetryableByCode[code]
}

// HTTPStatusForCode maps a canonical ErrorCode to its recommended HTTP status.
func HTTPStatusForCode(code ErrorCode) int {
	if status, ok := httpStatusByCode[code]; ok {
		return status
	}
	return 500
}

// HTTPStatusForError maps any error (extracting ArgusError if present) to an HTTP status.
func HTTPStatusForError(err error) int {
	var ae *ArgusError
	if errors.As(err, &ae) {
		return HTTPStatusForCode(ae.Code)
	}
	return 500
}

// ArgusError is the structured base error emitted across package boundaries.
type ArgusError struct {
	Code      ErrorCode
	Message   string
	Retryable bool
	Details   map[string]any
	Cause     error
}

// NewArgusError constructs an ArgusError with copied details and optional cause.
func NewArgusError(code ErrorCode, message string, retryable *bool, details map[string]any, cause error) *ArgusError {
	if code == "" {
		code = CodeUnknown
	}
	r := DefaultRetryable(code)
	if retryable != nil {
		r = *retryable
	}
	var cloned map[string]any
	if len(details) > 0 {
		cloned = maps.Clone(details)
	} else {
		cloned = map[string]any{}
	}
	return &ArgusError{
		Code:      code,
		Message:   message,
		Retryable: r,
		Details:   cloned,
		Cause:     cause,
	}
}

func (e *ArgusError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

func (e *ArgusError) Unwrap() error {
	return e.Cause
}

// ToMap serializes the error into the canonical JSON-compatible payload.
func (e *ArgusError) ToMap() map[string]any {
	detailsCopy := map[string]any{}
	if len(e.Details) > 0 {
		detailsCopy = maps.Clone(e.Details)
	}
	return map[string]any{
		"error_code": string(e.Code),
		"message":    e.Message,
		"retryable":  e.Retryable,
		"details":    detailsCopy,
	}
}

// IsRetryable reports whether err is an ArgusError marked retryable.
func IsRetryable(err error) bool {
	var ae *ArgusError
	if errors.As(err, &ae) {
		return ae.Retryable
	}
	return false
}

// HasCode reports whether err wraps an ArgusError with the given ErrorCode.
func HasCode(err error, code ErrorCode) bool {
	var ae *ArgusError
	if errors.As(err, &ae) {
		return ae.Code == code
	}
	return false
}

// TransientError creates a retryable ArgusError (defaults to CodeUnknown if code is empty).
func TransientError(message string, details map[string]any) *ArgusError {
	r := true
	return NewArgusError(CodeUnknown, message, &r, details, nil)
}

// PermanentError creates a non-retryable ArgusError (defaults to CodeUnknown if code is empty).
func PermanentError(message string, details map[string]any) *ArgusError {
	r := false
	return NewArgusError(CodeUnknown, message, &r, details, nil)
}

// ConfigurationError creates a non-retryable CONFIGURATION error.
func ConfigurationError(message string, details map[string]any) *ArgusError {
	r := false
	return NewArgusError(CodeConfiguration, message, &r, details, nil)
}

// OperationTimeoutError creates a retryable TIMEOUT error.
func OperationTimeoutError(message string, details map[string]any, cause error) *ArgusError {
	r := true
	return NewArgusError(CodeTimeout, message, &r, details, cause)
}

// OperationCanceledError creates a non-retryable CANCELED error.
func OperationCanceledError(message string, details map[string]any, cause error) *ArgusError {
	r := false
	return NewArgusError(CodeCanceled, message, &r, details, cause)
}

// BackpressureError creates a retryable BACKPRESSURE error.
func BackpressureError(message string, details map[string]any) *ArgusError {
	r := true
	return NewArgusError(CodeBackpressure, message, &r, details, nil)
}

// ConflictError creates a retryable CONFLICT error.
func ConflictError(message string, details map[string]any) *ArgusError {
	r := true
	return NewArgusError(CodeConflict, message, &r, details, nil)
}

// NotFoundError creates a non-retryable NOT_FOUND error.
func NotFoundError(message string, details map[string]any) *ArgusError {
	r := false
	return NewArgusError(CodeNotFound, message, &r, details, nil)
}

// IdempotencyConflictError creates a non-retryable IDEMPOTENCY_CONFLICT error.
func IdempotencyConflictError(message string, details map[string]any) *ArgusError {
	r := false
	return NewArgusError(CodeIdempotencyConflict, message, &r, details, nil)
}

// ExternalDependencyError creates an EXTERNAL_DEPENDENCY error (retryable defaults to true).
func ExternalDependencyError(message string, retryable *bool, details map[string]any, cause error) *ArgusError {
	if retryable == nil {
		r := true
		retryable = &r
	}
	return NewArgusError(CodeExternalDependency, message, retryable, details, cause)
}

// RateLimitError creates a retryable RATE_LIMIT error.
func RateLimitError(message string, retryAfterSeconds float64, key string) *ArgusError {
	r := true
	if message == "" {
		message = "Rate limit exceeded"
	}
	return NewArgusError(CodeRateLimit, message, &r, map[string]any{
		"key":                 key,
		"retry_after_seconds": retryAfterSeconds,
	}, nil)
}

// CircuitOpenError is raised when a circuit breaker rejects calls while OPEN or HALF_OPEN full.
type CircuitOpenError struct {
	Err               *ArgusError
	RetryAfterSeconds *float64
}

// NewCircuitOpenError constructs a CircuitOpenError with clamped retry-after metadata.
func NewCircuitOpenError(message string, retryAfterSeconds *float64, details map[string]any) *CircuitOpenError {
	if message == "" {
		message = "Circuit breaker is open"
	}
	merged := map[string]any{}
	if len(details) > 0 {
		maps.Copy(merged, details)
	}
	var clamped *float64
	if retryAfterSeconds != nil {
		v := *retryAfterSeconds
		if v < 0 {
			v = 0
		}
		clamped = &v
		if _, exists := merged["retry_after_seconds"]; !exists {
			merged["retry_after_seconds"] = v
		}
	}
	r := true
	return &CircuitOpenError{
		Err:               NewArgusError(CodeCircuitOpen, message, &r, merged, nil),
		RetryAfterSeconds: clamped,
	}
}

func (e *CircuitOpenError) Error() string { return e.Err.Error() }
func (e *CircuitOpenError) Unwrap() error { return e.Err }

// RetryExhaustedError is raised when a retry policy exhausts all attempts.
type RetryExhaustedError struct {
	Err      *ArgusError
	Attempts int
}

// NewRetryExhaustedError constructs a non-retryable RetryExhaustedError wrapping the last failure.
func NewRetryExhaustedError(message string, attempts int, details map[string]any, cause error) *RetryExhaustedError {
	merged := map[string]any{}
	if len(details) > 0 {
		maps.Copy(merged, details)
	}
	if _, exists := merged["attempts"]; !exists {
		merged["attempts"] = attempts
	}
	r := false
	return &RetryExhaustedError{
		Err:      NewArgusError(CodeRetryExhausted, message, &r, merged, cause),
		Attempts: attempts,
	}
}

func (e *RetryExhaustedError) Error() string { return e.Err.Error() }
func (e *RetryExhaustedError) Unwrap() error { return e.Err }
