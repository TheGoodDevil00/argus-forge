package mail

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/jackc/pgx/v5"
)

// SuppressionReason records why an email address was suppressed.
type SuppressionReason string

const (
	ReasonHardBounce SuppressionReason = "HARD_BOUNCE"
	ReasonComplaint  SuppressionReason = "COMPLAINT"
	ReasonManual     SuppressionReason = "MANUAL"
)

// SuppressionEntry describes a suppressed recipient record.
type SuppressionEntry struct {
	Email     string
	Reason    SuppressionReason
	Detail    *string
	CreatedAt time.Time
}

// NormalizeEmail lowercases and trims an email address after basic validation.
func NormalizeEmail(address string) (string, error) {
	cleaned := strings.ToLower(strings.TrimSpace(address))
	if cleaned == "" || !strings.Contains(cleaned, "@") {
		return "", core.ConfigurationError("Invalid email address", map[string]any{"email": address})
	}
	return cleaned, nil
}

// SuppressionStore abstracts email bounce/complaint suppression persistence.
type SuppressionStore interface {
	IsSuppressed(ctx context.Context, email string) (bool, error)
	Suppress(ctx context.Context, email string, reason SuppressionReason, detail *string) error
	Unsuppress(ctx context.Context, email string) error
}

// InMemorySuppressionStore is a thread-safe in-memory SuppressionStore for tests.
type InMemorySuppressionStore struct {
	clock   core.Clock
	mu      sync.RWMutex
	entries map[string]SuppressionEntry
}

// NewInMemorySuppressionStore creates an InMemorySuppressionStore.
func NewInMemorySuppressionStore(clock core.Clock) *InMemorySuppressionStore {
	if clock == nil {
		clock = core.DefaultClock
	}
	return &InMemorySuppressionStore{
		clock:   clock,
		entries: make(map[string]SuppressionEntry),
	}
}

func (s *InMemorySuppressionStore) IsSuppressed(_ context.Context, email string) (bool, error) {
	norm, err := NormalizeEmail(email)
	if err != nil {
		return false, err
	}
	s.mu.RLock()
	_, ok := s.entries[norm]
	s.mu.RUnlock()
	return ok, nil
}

func (s *InMemorySuppressionStore) Suppress(_ context.Context, email string, reason SuppressionReason, detail *string) error {
	norm, err := NormalizeEmail(email)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.entries[norm] = SuppressionEntry{
		Email:     norm,
		Reason:    reason,
		Detail:    detail,
		CreatedAt: s.clock.UTCNow(),
	}
	s.mu.Unlock()
	return nil
}

func (s *InMemorySuppressionStore) Unsuppress(_ context.Context, email string) error {
	norm, err := NormalizeEmail(email)
	if err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.entries, norm)
	s.mu.Unlock()
	return nil
}

// PostgresSuppressionStore persists suppressed recipients in argus_mail_suppressions.
type PostgresSuppressionStore struct {
	engine *db.DatabaseEngine
	clock  core.Clock
}

// NewPostgresSuppressionStore creates a PostgresSuppressionStore.
func NewPostgresSuppressionStore(engine *db.DatabaseEngine, clock core.Clock) (*PostgresSuppressionStore, error) {
	if engine == nil {
		return nil, core.ConfigurationError("DatabaseEngine must be non-nil", nil)
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	return &PostgresSuppressionStore{engine: engine, clock: clock}, nil
}

func (s *PostgresSuppressionStore) IsSuppressed(ctx context.Context, email string) (bool, error) {
	norm, err := NormalizeEmail(email)
	if err != nil {
		return false, err
	}
	return db.SessionScope(ctx, s.engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (bool, error) {
		var found string
		err := tx.QueryRow(c, "SELECT email FROM argus_mail_suppressions WHERE email = $1 LIMIT 1", norm).Scan(&found)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return true, nil
	})
}

func (s *PostgresSuppressionStore) Suppress(ctx context.Context, email string, reason SuppressionReason, detail *string) error {
	norm, err := NormalizeEmail(email)
	if err != nil {
		return err
	}
	now := s.clock.UTCNow()
	_, err = db.SessionScope(ctx, s.engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, execErr := tx.Exec(
			c,
			`INSERT INTO argus_mail_suppressions (email, reason, detail, created_at)
			 VALUES ($1, $2, $3, $4)
			 ON CONFLICT (email) DO UPDATE
			 SET reason = EXCLUDED.reason,
			     detail = EXCLUDED.detail`,
			norm, string(reason), detail, now,
		)
		return struct{}{}, execErr
	})
	return err
}

func (s *PostgresSuppressionStore) Unsuppress(ctx context.Context, email string) error {
	norm, err := NormalizeEmail(email)
	if err != nil {
		return err
	}
	_, err = db.SessionScope(ctx, s.engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, execErr := tx.Exec(c, "DELETE FROM argus_mail_suppressions WHERE email = $1", norm)
		return struct{}{}, execErr
	})
	return err
}
