package core

import (
	"context"
	"time"
)

// IdempotencyStatus represents the lifecycle state of an idempotency record.
type IdempotencyStatus string

const (
	IdempotencyInProgress IdempotencyStatus = "IN_PROGRESS"
	IdempotencyCompleted  IdempotencyStatus = "COMPLETED"
)

// IdempotencyRecord stores key ownership, request hash, and cached response payload.
type IdempotencyRecord struct {
	Key             string
	RequestHash     string
	Status          IdempotencyStatus
	ResponsePayload any
	ResponseJSON    *string
	CreatedAt       time.Time
	ExpiresAt       time.Time
}

// AcquireOutcome reports whether the caller acquired the idempotency lock or observed an existing record.
type AcquireOutcome struct {
	Acquired bool
	Record   *IdempotencyRecord
}

// IdempotencyStore abstracts durable (PostgreSQL) or in-memory idempotency lock persistence.
type IdempotencyStore interface {
	TryAcquire(ctx context.Context, key, requestHash string, ttlSeconds float64) (AcquireOutcome, error)
	Complete(ctx context.Context, key, requestHash string, responsePayload any) error
	Release(ctx context.Context, key, requestHash string) error
}
