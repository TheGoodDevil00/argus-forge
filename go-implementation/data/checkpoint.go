package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/jackc/pgx/v5"
)

// Checkpoint represents a persisted resumable job cursor.
type Checkpoint struct {
	JobName   string
	Cursor    any
	UpdatedAt time.Time
}

// CheckpointStore abstracts resumable pipeline checkpoint persistence.
type CheckpointStore interface {
	Load(ctx context.Context, jobName string) (*Checkpoint, error)
	Save(ctx context.Context, jobName string, cursor any) (Checkpoint, error)
	Clear(ctx context.Context, jobName string) error
}

// InMemoryCheckpointStore stores checkpoints in process memory.
type InMemoryCheckpointStore struct {
	clock core.Clock
	mu    sync.Mutex
	data  map[string]Checkpoint
}

// NewInMemoryCheckpointStore creates an InMemoryCheckpointStore.
func NewInMemoryCheckpointStore(clock core.Clock) *InMemoryCheckpointStore {
	if clock == nil {
		clock = core.DefaultClock
	}
	return &InMemoryCheckpointStore{
		clock: clock,
		data:  make(map[string]Checkpoint),
	}
}

func (s *InMemoryCheckpointStore) Load(_ context.Context, jobName string) (*Checkpoint, error) {
	if jobName == "" {
		return nil, core.ConfigurationError("job_name must be non-empty", nil)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cp, ok := s.data[jobName]
	if !ok {
		return nil, nil
	}
	return &cp, nil
}

func (s *InMemoryCheckpointStore) Save(_ context.Context, jobName string, cursor any) (Checkpoint, error) {
	if jobName == "" {
		return Checkpoint{}, core.ConfigurationError("job_name must be non-empty", nil)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := Checkpoint{
		JobName:   jobName,
		Cursor:    cursor,
		UpdatedAt: s.clock.UTCNow(),
	}
	s.data[jobName] = cp
	return cp, nil
}

func (s *InMemoryCheckpointStore) Clear(_ context.Context, jobName string) error {
	if jobName == "" {
		return core.ConfigurationError("job_name must be non-empty", nil)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, jobName)
	return nil
}

// PostgresCheckpointStore persists pipeline checkpoints in argus_data_checkpoints.
type PostgresCheckpointStore struct {
	engine *db.DatabaseEngine
	clock  core.Clock
}

// NewPostgresCheckpointStore creates a PostgresCheckpointStore.
func NewPostgresCheckpointStore(engine *db.DatabaseEngine, clock core.Clock) (*PostgresCheckpointStore, error) {
	if engine == nil {
		return nil, core.ConfigurationError("DatabaseEngine must be non-nil", nil)
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	return &PostgresCheckpointStore{engine: engine, clock: clock}, nil
}

func (s *PostgresCheckpointStore) Load(ctx context.Context, jobName string) (*Checkpoint, error) {
	if jobName == "" {
		return nil, core.ConfigurationError("job_name must be non-empty", nil)
	}
	return db.SessionScope(ctx, s.engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (*Checkpoint, error) {
		var name string
		var cursorJSON string
		var updatedAt time.Time
		err := tx.QueryRow(
			c,
			"SELECT job_name, cursor_json, updated_at FROM argus_data_checkpoints WHERE job_name = $1",
			jobName,
		).Scan(&name, &cursorJSON, &updatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		var cursor any
		if err := json.Unmarshal([]byte(cursorJSON), &cursor); err != nil {
			return nil, core.ConfigurationError(fmt.Sprintf("Invalid checkpoint JSON: %v", err), nil)
		}
		return &Checkpoint{JobName: name, Cursor: cursor, UpdatedAt: updatedAt}, nil
	})
}

func (s *PostgresCheckpointStore) Save(ctx context.Context, jobName string, cursor any) (Checkpoint, error) {
	if jobName == "" {
		return Checkpoint{}, core.ConfigurationError("job_name must be non-empty", nil)
	}
	now := s.clock.UTCNow()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(cursor); err != nil {
		return Checkpoint{}, core.ConfigurationError(fmt.Sprintf("Failed to encode checkpoint cursor: %v", err), nil)
	}
	encoded := string(bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}))

	_, err := db.SessionScope(ctx, s.engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, execErr := tx.Exec(
			c,
			`INSERT INTO argus_data_checkpoints (job_name, cursor_json, updated_at)
			 VALUES ($1, $2, $3)
			 ON CONFLICT (job_name) DO UPDATE
			 SET cursor_json = EXCLUDED.cursor_json,
			     updated_at = EXCLUDED.updated_at`,
			jobName, encoded, now,
		)
		return struct{}{}, execErr
	})
	if err != nil {
		return Checkpoint{}, err
	}
	return Checkpoint{JobName: jobName, Cursor: cursor, UpdatedAt: now}, nil
}

func (s *PostgresCheckpointStore) Clear(ctx context.Context, jobName string) error {
	if jobName == "" {
		return core.ConfigurationError("job_name must be non-empty", nil)
	}
	_, err := db.SessionScope(ctx, s.engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, execErr := tx.Exec(c, "DELETE FROM argus_data_checkpoints WHERE job_name = $1", jobName)
		return struct{}{}, execErr
	})
	return err
}
