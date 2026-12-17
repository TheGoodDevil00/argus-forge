package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/concurrency"
	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/data"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/TheGoodDevil00/argus-forge/go/db/migrations"
	"github.com/TheGoodDevil00/argus-forge/go/examples/httpadapter"
	"github.com/TheGoodDevil00/argus-forge/go/mail"
	"github.com/TheGoodDevil00/argus-forge/go/resilience"
	"github.com/TheGoodDevil00/argus-forge/go/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("ARGUS_RUN_INTEGRATION") != "1" {
		t.Skip("Set ARGUS_RUN_INTEGRATION=1 with deploy/docker-compose.yml running")
	}
}

func newTestEngine(t *testing.T) *db.DatabaseEngine {
	t.Helper()
	requireIntegration(t)
	dsn := os.Getenv("ARGUS_TEST_DB_DSN")
	if dsn == "" {
		if os.Getenv("ARGUS_TEST_PGBOUNCER") == "1" {
			dsn = "postgresql://argus:argus@localhost:6432/argus_forge"
		} else {
			dsn = "postgresql://argus:argus@localhost:5432/argus_forge"
		}
	}
	settings := db.DefaultDatabaseSettings(core.NewSecretStr(dsn))
	settings.PgBouncerTransactionMode = os.Getenv("ARGUS_TEST_PGBOUNCER") == "1"
	engine, err := db.NewDatabaseEngine(settings, "integration-postgres", nil, nil, nil)
	if err != nil {
		t.Fatalf("NewDatabaseEngine: %v", err)
	}
	ctx := context.Background()
	if err := engine.Start(ctx); err != nil {
		t.Fatalf("engine.Start: %v", err)
	}
	t.Cleanup(func() {
		_ = engine.Stop(context.Background())
	})
	if err := migrations.EnsureCanonicalSchema(ctx, engine); err != nil {
		t.Fatalf("EnsureCanonicalSchema: %v", err)
	}
	return engine
}

func TestBulkCopyPostgres(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, `DROP TABLE IF EXISTS it_go_bulk_copy_events;
			CREATE TABLE it_go_bulk_copy_events (id INTEGER PRIMARY KEY, name VARCHAR(64) NOT NULL)`)
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("create table: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.SessionScope(context.Background(), engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			_, e := tx.Exec(c, "DROP TABLE IF EXISTS it_go_bulk_copy_events")
			return struct{}{}, e
		})
	})

	rows := make([][]any, 1000)
	for i := 0; i < 1000; i++ {
		rows[i] = []any{i + 1, fmt.Sprintf("event-%d", i+1)}
	}
	inserted, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (int64, error) {
		return db.CopyRecordsPostgres(c, tx, "it_go_bulk_copy_events", []string{"id", "name"}, rows, "")
	})
	if err != nil || inserted != 1000 {
		t.Fatalf("CopyRecordsPostgres: inserted=%d err=%v", inserted, err)
	}

	cnt, err := db.SessionScope(ctx, engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (int64, error) {
		var n int64
		err := tx.QueryRow(c, "SELECT COUNT(*) FROM it_go_bulk_copy_events").Scan(&n)
		return n, err
	})
	if err != nil || cnt != 1000 {
		t.Fatalf("count=%d err=%v", cnt, err)
	}
}

func TestKeysetPaginationUnderConcurrentInserts(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, `DROP TABLE IF EXISTS it_go_keyset_items;
			CREATE TABLE it_go_keyset_items (id INTEGER PRIMARY KEY, label VARCHAR(64) NOT NULL)`)
		if e != nil {
			return struct{}{}, e
		}
		rows := make([][]any, 10)
		for i := 1; i <= 10; i++ {
			rows[i-1] = []any{i, fmt.Sprintf("row-%d", i)}
		}
		_, e = db.BulkInsertChunks(c, tx, "it_go_keyset_items", []string{"id", "label"}, rows, 100)
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.SessionScope(context.Background(), engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			_, e := tx.Exec(c, "DROP TABLE IF EXISTS it_go_keyset_items")
			return struct{}{}, e
		})
	})

	scanID := func(rows pgx.Rows) (int64, error) {
		var id int64
		err := rows.Scan(&id)
		return id, err
	}
	extractID := func(id int64) []any { return []any{id} }

	page1, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (db.KeysetPage[int64], error) {
		return db.PaginateKeyset(
			c, tx,
			db.SelectQuery{Columns: "id", From: "it_go_keyset_items"},
			[]db.OrderSpec{{Column: "id", Direction: db.DirectionAsc}},
			nil, 4, db.DirectionAsc, scanID, extractID,
		)
	})
	if err != nil {
		t.Fatalf("page1: %v", err)
	}
	seen := append([]int64(nil), page1.Items...)

	// Concurrent insert before page 1 cursor
	_, err = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, "INSERT INTO it_go_keyset_items (id, label) VALUES (0, 'late-insert')")
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("late insert: %v", err)
	}

	cur := page1.NextCursor
	for cur != nil {
		page, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (db.KeysetPage[int64], error) {
			return db.PaginateKeyset(
				c, tx,
				db.SelectQuery{Columns: "id", From: "it_go_keyset_items"},
				[]db.OrderSpec{{Column: "id", Direction: db.DirectionAsc}},
				cur, 4, db.DirectionAsc, scanID, extractID,
			)
		})
		if err != nil {
			t.Fatalf("next page: %v", err)
		}
		seen = append(seen, page.Items...)
		cur = page.NextCursor
	}

	if len(seen) != 10 {
		t.Fatalf("expected 10 items, got %v", seen)
	}
	for i := 0; i < 10; i++ {
		if seen[i] != int64(i+1) {
			t.Fatalf("expected [1..10], got %v", seen)
		}
	}
}

func TestKeysetPaginationTimestampsUUIDsMixedOrder(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	type rowItem struct {
		ID        uuid.UUID
		CreatedAt time.Time
	}
	baseTS := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	seedRows := make([]rowItem, 6)
	for i := 1; i <= 6; i++ {
		seedRows[i-1] = rowItem{
			ID:        uuid.MustParse(fmt.Sprintf("00000000-0000-0000-0000-%012d", i)),
			CreatedAt: baseTS.Add(time.Duration(i/2) * time.Second),
		}
	}

	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, `DROP TABLE IF EXISTS it_go_keyset_events;
			CREATE TABLE it_go_keyset_events (id UUID PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL)`)
		if e != nil {
			return struct{}{}, e
		}
		rawRows := make([][]any, len(seedRows))
		for i, r := range seedRows {
			rawRows[i] = []any{r.ID, r.CreatedAt}
		}
		_, e = db.BulkInsertChunks(c, tx, "it_go_keyset_events", []string{"id", "created_at"}, rawRows, 100)
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.SessionScope(context.Background(), engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			_, e := tx.Exec(c, "DROP TABLE IF EXISTS it_go_keyset_events")
			return struct{}{}, e
		})
	})

	var collected []rowItem
	var cur *string
	for {
		page, err := db.SessionScope(ctx, engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (db.KeysetPage[rowItem], error) {
			return db.PaginateKeyset(
				c, tx,
				db.SelectQuery{Columns: "id, created_at", From: "it_go_keyset_events"},
				[]db.OrderSpec{
					{Column: "created_at", Direction: db.DirectionDesc},
					{Column: "id", Direction: db.DirectionAsc},
				},
				cur, 2, db.DirectionAsc,
				func(rows pgx.Rows) (rowItem, error) {
					var it rowItem
					err := rows.Scan(&it.ID, &it.CreatedAt)
					return it, err
				},
				func(it rowItem) []any { return []any{it.CreatedAt.UTC(), it.ID} },
			)
		})
		if err != nil {
			t.Fatalf("PaginateKeyset: %v", err)
		}
		collected = append(collected, page.Items...)
		if !page.HasMore {
			break
		}
		cur = page.NextCursor
	}

	expected := append([]rowItem(nil), seedRows...)
	sort.Slice(expected, func(i, j int) bool {
		if !expected[i].CreatedAt.Equal(expected[j].CreatedAt) {
			return expected[i].CreatedAt.After(expected[j].CreatedAt)
		}
		return expected[i].ID.String() < expected[j].ID.String()
	})
	if len(collected) != len(expected) {
		t.Fatalf("len=%d, want %d", len(collected), len(expected))
	}
	for i := range expected {
		if collected[i].ID != expected[i].ID {
			t.Fatalf("idx %d got %s, want %s", i, collected[i].ID, expected[i].ID)
		}
	}
}

func TestOutboxSkipLockedNoDoubleDelivery(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, "TRUNCATE TABLE argus_outbox_events RESTART IDENTITY")
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("truncate outbox: %v", err)
	}

	writer := db.NewOutboxWriter(nil)
	_, err = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		for i := 0; i < 20; i++ {
			if _, e := writer.Enqueue(c, tx, "test.item", map[string]any{"idx": i}, db.EnqueueOptions{}); e != nil {
				return struct{}{}, e
			}
		}
		return struct{}{}, nil
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	relayA, _ := db.NewOutboxRelay(engine, db.OutboxRelayConfig{Name: "relay-a", BatchSize: 5})
	relayB, _ := db.NewOutboxRelay(engine, db.OutboxRelayConfig{Name: "relay-b", BatchSize: 5})

	var mu sync.Mutex
	var delivered []int
	handler := func(_ context.Context, ev db.OutboxEvent) error {
		time.Sleep(10 * time.Millisecond)
		idx := int(ev.Payload["idx"].(float64))
		mu.Lock()
		delivered = append(delivered, idx)
		mu.Unlock()
		return nil
	}
	_ = relayA.RegisterHandler("test.item", handler)
	_ = relayB.RegisterHandler("test.item", handler)

	for {
		mu.Lock()
		doneCount := len(delivered)
		mu.Unlock()
		if doneCount >= 20 {
			break
		}
		var wg sync.WaitGroup
		var cA, cB int
		wg.Add(2)
		go func() { defer wg.Done(); cA, _ = relayA.ProcessOnce(ctx) }()
		go func() { defer wg.Done(); cB, _ = relayB.ProcessOnce(ctx) }()
		wg.Wait()
		if cA+cB == 0 {
			break
		}
	}

	sort.Ints(delivered)
	if len(delivered) != 20 {
		t.Fatalf("delivered %d events, want 20: %v", len(delivered), delivered)
	}
	for i := 0; i < 20; i++ {
		if delivered[i] != i {
			t.Fatalf("delivered[%d]=%d, want %d", i, delivered[i], i)
		}
	}
}

func TestOutboxLeaseExpiryCASBackoffAndDeadLetter(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, "TRUNCATE TABLE argus_outbox_events RESTART IDENTITY")
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("truncate outbox: %v", err)
	}

	clk := testutil.NewFakeClock(1_700_000_000, false)
	writer := db.NewOutboxWriter(clk)
	eventID, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (int64, error) {
		return writer.Enqueue(c, tx, "go.lifecycle", map[string]any{"order": 42}, db.EnqueueOptions{MaxAttempts: 2})
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	backoff, err := resilience.NewFixedBackoff(5.0)
	if err != nil {
		t.Fatalf("NewFixedBackoff: %v", err)
	}

	enteredZombie := make(chan struct{})
	releaseZombie := make(chan struct{})
	relayZombie, err := db.NewOutboxRelay(engine, db.OutboxRelayConfig{
		Name:         "go-zombie",
		BatchSize:    1,
		LeaseSeconds: 2.0,
		Backoff:      backoff,
		Clock:        clk,
	})
	if err != nil {
		t.Fatalf("NewOutboxRelay zombie: %v", err)
	}
	_ = relayZombie.RegisterHandler("go.lifecycle", func(context.Context, db.OutboxEvent) error {
		close(enteredZombie)
		<-releaseZombie
		return nil
	})
	zombieDone := make(chan error, 1)
	go func() {
		_, rErr := relayZombie.ProcessOnce(ctx)
		zombieDone <- rErr
	}()
	<-enteredZombie

	// Advance past lease so fresh relay reclaims (claim_version 1 -> 2) and hits retryable error.
	clk.Advance(3.0)
	var attemptsSeen int
	relayFresh, err := db.NewOutboxRelay(engine, db.OutboxRelayConfig{
		Name:         "go-fresh",
		BatchSize:    1,
		LeaseSeconds: 2.0,
		Backoff:      backoff,
		Clock:        clk,
	})
	if err != nil {
		t.Fatalf("NewOutboxRelay fresh: %v", err)
	}
	_ = relayFresh.RegisterHandler("go.lifecycle", func(context.Context, db.OutboxEvent) error {
		attemptsSeen++
		return fmt.Errorf("boom-%d", attemptsSeen)
	})
	if count, err := relayFresh.ProcessOnce(ctx); err != nil || count != 1 {
		t.Fatalf("relayFresh attempt 1: count=%d err=%v", count, err)
	}

	// Release zombie: its stale claim_version=1 finalize must not touch the row.
	close(releaseZombie)
	<-zombieDone

	type outboxRowState struct {
		status   string
		attempts int
		cv       int
		lastErr  *string
	}
	st1, err := db.SessionScope(ctx, engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (outboxRowState, error) {
		var r outboxRowState
		qErr := tx.QueryRow(c, "SELECT status, attempts, claim_version FROM argus_outbox_events WHERE id = $1", eventID).Scan(&r.status, &r.attempts, &r.cv)
		return r, qErr
	})
	_ = txQueryCheck(t, err, st1.status, db.OutboxPending, st1.attempts, 1, st1.cv, 2)

	// Before 5s backoff expires, nothing is claimed.
	clk.Advance(2.0)
	if count, err := relayFresh.ProcessOnce(ctx); err != nil || count != 0 {
		t.Fatalf("expected 0 claimed during backoff, got count=%d err=%v", count, err)
	}

	// After 5s backoff, attempt 2 fails and hits max_attempts=2 -> DEAD_LETTER.
	clk.Advance(4.0)
	if count, err := relayFresh.ProcessOnce(ctx); err != nil || count != 1 {
		t.Fatalf("relayFresh attempt 2: count=%d err=%v", count, err)
	}
	st2, err := db.SessionScope(ctx, engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (outboxRowState, error) {
		var r outboxRowState
		qErr := tx.QueryRow(c, "SELECT status, attempts, last_error FROM argus_outbox_events WHERE id = $1", eventID).Scan(&r.status, &r.attempts, &r.lastErr)
		return r, qErr
	})
	if err != nil || st2.status != string(db.OutboxDeadLetter) || st2.attempts != 2 || st2.lastErr == nil || !strings.Contains(*st2.lastErr, "boom-2") {
		t.Fatalf("expected DEAD_LETTER attempt=2 last_error=*boom-2*, got %#v err=%v", st2, err)
	}
}

func txQueryCheck(t *testing.T, err error, status string, wantStatus db.OutboxStatus, attempts, wantAttempts, cv, wantCV int) struct{} {
	t.Helper()
	if err != nil || status != string(wantStatus) || attempts != wantAttempts || cv != wantCV {
		t.Fatalf("unexpected row state: status=%s attempts=%d cv=%d err=%v", status, attempts, cv, err)
	}
	return struct{}{}
}

func TestPostgresIdempotencyCTEAndExecuteIdempotentTx(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, `TRUNCATE TABLE argus_idempotency_keys;
			DROP TABLE IF EXISTS test_go_idem_tx_items;
			CREATE TABLE test_go_idem_tx_items (id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, label VARCHAR(64) NOT NULL)`)
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.SessionScope(context.Background(), engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			_, e := tx.Exec(c, "DROP TABLE IF EXISTS test_go_idem_tx_items")
			return struct{}{}, e
		})
	})

	clk := testutil.NewFakeClock(0, false)
	store, _ := db.NewPostgresIdempotencyStore(engine, clk)
	reqHash := "abc123"
	first, err := store.TryAcquire(ctx, "k-1", reqHash, 10.0)
	if err != nil || !first.Acquired {
		t.Fatalf("first TryAcquire: %#v err=%v", first, err)
	}
	if err := store.Complete(ctx, "k-1", reqHash, map[string]any{"ok": 1}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	replay, err := store.TryAcquire(ctx, "k-1", reqHash, 10.0)
	if err != nil || replay.Acquired || replay.Record == nil || *replay.Record.ResponseJSON != `{"ok":1}` {
		t.Fatalf("replay TryAcquire: %#v err=%v", replay, err)
	}
	clk.Advance(11.0)
	reclaimed, err := store.TryAcquire(ctx, "k-1", reqHash, 10.0)
	if err != nil || !reclaimed.Acquired {
		t.Fatalf("reclaim TryAcquire: %#v err=%v", reclaimed, err)
	}
	clk.Advance(11.0)
	deleted, err := store.CleanupExpired(ctx, 10)
	if err != nil || deleted != 1 {
		t.Fatalf("CleanupExpired: deleted=%d err=%v", deleted, err)
	}

	// Single-transaction ExecuteIdempotentTx
	calls := 0
	type outT struct {
		ID int64 `json:"id"`
	}
	fn := func(c context.Context, tx pgx.Tx) (outT, error) {
		calls++
		var id int64
		err := tx.QueryRow(c, "INSERT INTO test_go_idem_tx_items (label) VALUES ('alpha') RETURNING id").Scan(&id)
		return outT{ID: id}, err
	}
	out1, err := db.ExecuteIdempotentTx(ctx, engine, "tx-key-1", map[string]any{"label": "alpha"}, 60, "", nil, nil, fn)
	if err != nil {
		t.Fatalf("ExecuteIdempotentTx 1: %v", err)
	}
	out2, err := db.ExecuteIdempotentTx(ctx, engine, "tx-key-1", map[string]any{"label": "alpha"}, 60, "", nil, nil, fn)
	if err != nil || out1 != out2 || calls != 1 {
		t.Fatalf("ExecuteIdempotentTx replay: out1=%v out2=%v calls=%d err=%v", out1, out2, calls, err)
	}
	_, conflictErr := db.ExecuteIdempotentTx(ctx, engine, "tx-key-1", map[string]any{"label": "different"}, 60, "", nil, nil, fn)
	if !core.HasCode(conflictErr, core.CodeIdempotencyConflict) {
		t.Fatalf("expected IdempotencyConflictError, got %v", conflictErr)
	}

	_, boomErr := db.ExecuteIdempotentTx(ctx, engine, "tx-key-fail", map[string]any{"label": "fail"}, 60, "", nil, nil, func(c context.Context, tx pgx.Tx) (outT, error) {
		_, _ = tx.Exec(c, "INSERT INTO test_go_idem_tx_items (label) VALUES ('should-rollback')")
		return outT{}, errors.New("boom")
	})
	if boomErr == nil {
		t.Fatalf("expected boom error")
	}

	labels, err := db.SessionScope(ctx, engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) ([]string, error) {
		rows, qErr := tx.Query(c, "SELECT label FROM test_go_idem_tx_items")
		if qErr != nil {
			return nil, qErr
		}
		defer rows.Close()
		var res []string
		for rows.Next() {
			var l string
			_ = rows.Scan(&l)
			res = append(res, l)
		}
		return res, nil
	})
	if err != nil || len(labels) != 1 || labels[0] != "alpha" {
		t.Fatalf("expected [alpha], got %v err=%v", labels, err)
	}

	// Non-default isolation levels on SessionScope and ExecuteIdempotentTx.
	if isoRes, err := db.SessionScope(ctx, engine, db.SessionOptions{IsolationLevel: db.IsolationSerializable}, func(c context.Context, tx pgx.Tx) (int, error) {
		var n int
		return n, tx.QueryRow(c, "SELECT COUNT(*) FROM test_go_idem_tx_items").Scan(&n)
	}); err != nil || isoRes != 1 {
		t.Fatalf("SessionScope SERIALIZABLE failed: res=%d err=%v", isoRes, err)
	}
	isoTx, err := db.ExecuteIdempotentTx(ctx, engine, "tx-key-iso", map[string]any{"iso": "rr"}, 60, db.IsolationRepeatableRead, nil, nil, fn)
	if err != nil || isoTx.ID == 0 {
		t.Fatalf("ExecuteIdempotentTx REPEATABLE READ failed: res=%#v err=%v", isoTx, err)
	}

	// Flagship cross-module composition: IdempotencyExecutor + PostgresIdempotencyStore directly.
	execPG, err := concurrency.NewIdempotencyExecutor(store, 60.0, nil)
	if err != nil {
		t.Fatalf("NewIdempotencyExecutor(PostgresIdempotencyStore): %v", err)
	}
	var extCalls int
	e1, err := concurrency.ExecuteIdempotent(ctx, execPG, "go-exec-pg-1", map[string]any{"v": 1}, func(context.Context) (int, error) {
		extCalls++
		return 77, nil
	})
	e2, err2 := concurrency.ExecuteIdempotent(ctx, execPG, "go-exec-pg-1", map[string]any{"v": 1}, func(context.Context) (int, error) {
		extCalls++
		return 88, nil
	})
	if err != nil || err2 != nil || e1 != 77 || e2 != 77 || extCalls != 1 {
		t.Fatalf("IdempotencyExecutor + PostgresIdempotencyStore failed: e1=%d e2=%d calls=%d err=%v %v", e1, e2, extCalls, err, err2)
	}
}

func TestDeadlockRecovery(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, `DROP TABLE IF EXISTS it_go_deadlock_accounts;
			CREATE TABLE it_go_deadlock_accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL);
			INSERT INTO it_go_deadlock_accounts (id, balance) VALUES (1, 100), (2, 100);`)
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.SessionScope(context.Background(), engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			_, e := tx.Exec(c, "DROP TABLE IF EXISTS it_go_deadlock_accounts")
			return struct{}{}, e
		})
	})

	var arrived atomic.Int32
	barrierCh := make(chan struct{})
	var barrierOnce sync.Once
	var retries atomic.Int32

	worker := func(firstID, secondID int) error {
		_, err := db.RunInTxWithRetry(ctx, engine, db.SessionOptions{}, nil, nil, nil, nil, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			retries.Add(1)
			if _, e := tx.Exec(c, "UPDATE it_go_deadlock_accounts SET balance = balance + 1 WHERE id = $1", firstID); e != nil {
				return struct{}{}, e
			}
			if arrived.Add(1) == 2 {
				barrierOnce.Do(func() { close(barrierCh) })
			} else {
				select {
				case <-barrierCh:
				case <-time.After(2 * time.Second):
				}
			}
			_, e := tx.Exec(c, "UPDATE it_go_deadlock_accounts SET balance = balance + 1 WHERE id = $1", secondID)
			return struct{}{}, e
		})
		return err
	}

	var wg sync.WaitGroup
	var err1, err2 error
	wg.Add(2)
	go func() { defer wg.Done(); err1 = worker(1, 2) }()
	go func() { defer wg.Done(); err2 = worker(2, 1) }()
	wg.Wait()

	if err1 != nil || err2 != nil {
		t.Fatalf("deadlock recovery failed: err1=%v err2=%v", err1, err2)
	}
	if retries.Load() < 3 {
		t.Fatalf("expected >= 3 attempts across deadlock, got %d", retries.Load())
	}
}

func TestSmtpDeliveryAgainstMailpit(t *testing.T) {
	requireIntegration(t)
	host := os.Getenv("ARGUS_TEST_SMTP_HOST")
	if host == "" {
		host = "localhost"
	}
	port := 1025
	if raw := os.Getenv("ARGUS_TEST_SMTP_PORT"); raw != "" {
		if p, err := strconv.Atoi(raw); err == nil {
			port = p
		}
	}

	settings := mail.DefaultSmtpSettings(host, port)
	settings.StartTLS = false
	transport, err := mail.NewSmtpTransport(settings, "it-smtp", nil, nil)
	if err != nil {
		t.Fatalf("NewSmtpTransport: %v", err)
	}
	ctx := context.Background()
	if err := transport.Start(ctx); err != nil {
		t.Fatalf("transport.Start: %v", err)
	}
	defer func() { _ = transport.Stop(context.Background()) }()

	sender, err := mail.NewMailSender(transport, mail.MailSenderConfig{})
	if err != nil {
		t.Fatalf("NewMailSender: %v", err)
	}
	from, _ := mail.NewEmailAddress("noreply@argus-forge.local", nil)
	to, _ := mail.NewEmailAddress("sink@example.com", nil)
	subject := fmt.Sprintf("Argus Forge Go Integration %d", time.Now().UnixNano())
	body := "Hello from Go integration test"
	res, err := sender.Send(ctx, mail.EmailMessageData{
		Sender:   from,
		To:       []mail.EmailAddress{to},
		Subject:  subject,
		TextBody: &body,
	})
	if err != nil || !res.Sent || res.MessageID == nil {
		t.Fatalf("sender.Send failed: res=%#v err=%v", res, err)
	}

	mailpitHTTP := os.Getenv("ARGUS_TEST_MAILPIT_HTTP")
	if mailpitHTTP == "" {
		mailpitHTTP = "http://localhost:8025"
	}
	var found bool
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !found {
		httpResp, httpErr := http.Get(strings.TrimRight(mailpitHTTP, "/") + "/api/v1/messages")
		if httpErr == nil {
			raw, _ := io.ReadAll(httpResp.Body)
			_ = httpResp.Body.Close()
			if strings.Contains(string(raw), subject) {
				found = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !found {
		t.Fatalf("expected Mailpit HTTP inbox %s to contain subject %q", mailpitHTTP, subject)
	}
}

func TestOrdersAppHTTPAdapter(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	app, err := httpadapter.NewOrdersApp(engine)
	if err != nil {
		t.Fatalf("NewOrdersApp: %v", err)
	}
	if err := app.Startup(ctx); err != nil {
		t.Fatalf("Startup: %v", err)
	}
	// Note: Shutdown stops engine, so clean up table before shutdown.
	_, _ = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, "TRUNCATE TABLE argus_idempotency_keys, argus_outbox_events, example_http_orders RESTART IDENTITY")
		return struct{}{}, e
	})

	srv := httptest.NewServer(app.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	reqBody := []byte(`{"sku":"pro-plan"}`)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/orders", bytes.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "http-k-1")
	req.Header.Set("X-Request-Id", "corr-http-1")

	r1, err := http.DefaultClient.Do(req)
	if err != nil || r1.StatusCode != http.StatusCreated {
		t.Fatalf("POST /orders 1: resp=%v err=%v", r1, err)
	}
	var out1 map[string]any
	_ = json.NewDecoder(r1.Body).Decode(&out1)
	_ = r1.Body.Close()

	req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/orders", bytes.NewReader(reqBody))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Idempotency-Key", "http-k-1")
	r2, err := http.DefaultClient.Do(req2)
	if err != nil || r2.StatusCode != http.StatusCreated {
		t.Fatalf("POST /orders replay: resp=%v err=%v", r2, err)
	}
	var out2 map[string]any
	_ = json.NewDecoder(r2.Body).Decode(&out2)
	_ = r2.Body.Close()
	if out1["order_id"] != out2["order_id"] {
		t.Fatalf("replay order_id mismatch: %v vs %v", out1, out2)
	}

	req3, _ := http.NewRequest(http.MethodPost, srv.URL+"/orders", bytes.NewReader([]byte(`{"sku":"other"}`)))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("Idempotency-Key", "http-k-1")
	r3, err := http.DefaultClient.Do(req3)
	if err != nil || r3.StatusCode != http.StatusConflict {
		t.Fatalf("POST /orders conflict: resp=%v err=%v", r3, err)
	}
	_ = r3.Body.Close()

	_ = app.Shutdown(context.Background())
}

func TestOrderBatcherConcurrentIdempotencyConflictExpiryAndDrain(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	if err := migrations.EnsureOrderProcedures(ctx, engine); err != nil {
		t.Fatalf("EnsureOrderProcedures: %v", err)
	}
	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		if _, e := tx.Exec(c, `CREATE TABLE IF NOT EXISTS example_http_orders (
			id  INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
			sku VARCHAR(64) NOT NULL
		)`); e != nil {
			return struct{}{}, e
		}
		_, e := tx.Exec(c, "TRUNCATE TABLE argus_idempotency_keys, argus_outbox_events, example_http_orders RESTART IDENTITY")
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("setup tables: %v", err)
	}

	batcher, err := httpadapter.NewOrderBatcher(engine, httpadapter.OrderBatcherConfig{
		TableName:      "example_http_orders",
		Workers:        2,
		MaxBatchSize:   16,
		BatchWindow:    15 * time.Millisecond,
		QueueCapacity:  128,
		OutboxTopic:    "order.created",
		MaxAttempts:    5,
		BurstThreshold: 1,
	})
	if err != nil {
		t.Fatalf("NewOrderBatcher: %v", err)
	}
	if err := batcher.Start(ctx); err != nil {
		t.Fatalf("batcher.Start: %v", err)
	}
	t.Cleanup(func() {
		_ = batcher.Stop(context.Background())
	})

	// 1. Concurrent identical keys in the same micro-batch -> 1 order row, identical order_id across all callers.
	const dupCallers = 6
	dupResps := make([]string, dupCallers)
	dupErrs := make([]error, dupCallers)
	var wg sync.WaitGroup
	wg.Add(dupCallers)
	skuHashA := db.CanonicalRequestHashSKU("sku-dup")
	for i := range dupCallers {
		go func(idx int) {
			defer wg.Done()
			dupResps[idx], dupErrs[idx] = batcher.Submit(ctx, "batch-dup-key", skuHashA, "sku-dup", 60.0, false, "", "corr-dup")
		}(i)
	}
	wg.Wait()
	for i, e := range dupErrs {
		if e != nil || dupResps[i] == "" {
			t.Fatalf("dup caller %d failed: resp=%q err=%v", i, dupResps[i], e)
		}
		if dupResps[i] != dupResps[0] {
			t.Fatalf("dup caller %d mismatch: %q vs %q", i, dupResps[i], dupResps[0])
		}
	}

	// 2. Conflicting payload on same key + sibling unique keys in same batch -> sibling commits, mismatch gets 409.
	conflictKey := "batch-conflict-key"
	hashRight := db.CanonicalRequestHashSKU("sku-right")
	hashWrong := db.CanonicalRequestHashSKU("sku-wrong")
	hashSib := db.CanonicalRequestHashSKU("sku-sib")

	// Seed winner first, then fire conflict + sibling together in same micro-batch.
	winnerJSON, wErr := batcher.Submit(ctx, conflictKey, hashRight, "sku-right", 60.0, false, "", "c1")
	if wErr != nil || winnerJSON == "" {
		t.Fatalf("winner failed: %q err=%v", winnerJSON, wErr)
	}
	var conflictErr, sibErr error
	var sibJSON string
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, conflictErr = batcher.Submit(ctx, conflictKey, hashWrong, "sku-wrong", 60.0, false, "", "c2")
	}()
	go func() {
		defer wg.Done()
		sibJSON, sibErr = batcher.Submit(ctx, "batch-sibling-key", hashSib, "sku-sib", 60.0, true, `{"order_id":__ORDER_ID__}`, "c3")
	}()
	wg.Wait()
	if !core.HasCode(conflictErr, core.CodeIdempotencyConflict) {
		t.Fatalf("expected IdempotencyConflictError on mismatched key, got %v", conflictErr)
	}
	if sibErr != nil || sibJSON == "" {
		t.Fatalf("sibling in mixed batch failed: resp=%q err=%v", sibJSON, sibErr)
	}

	// 2b. Same-key conflicting payloads in the same unseeded micro-batch -> exactly 1 succeeds, 1 gets 409.
	var rErr1, rErr2 error
	var rJSON1, rJSON2 string
	wg.Add(2)
	go func() {
		defer wg.Done()
		rJSON1, rErr1 = batcher.Submit(ctx, "batch-intra-conflict", hashRight, "sku-right", 60.0, false, "", "rc1")
	}()
	go func() {
		defer wg.Done()
		rJSON2, rErr2 = batcher.Submit(ctx, "batch-intra-conflict", hashWrong, "sku-wrong", 60.0, false, "", "rc2")
	}()
	wg.Wait()
	okCount := 0
	conflictCount := 0
	for idx, e := range []error{rErr1, rErr2} {
		respStr := rJSON1
		if idx == 1 {
			respStr = rJSON2
		}
		if e == nil && respStr != "" {
			okCount++
		} else if core.HasCode(e, core.CodeIdempotencyConflict) {
			conflictCount++
		} else {
			t.Fatalf("unexpected error in intra-batch conflict: %v", e)
		}
	}
	if okCount != 1 || conflictCount != 1 {
		t.Fatalf("expected 1 ok and 1 conflict in intra-batch race, got ok=%d conflict=%d", okCount, conflictCount)
	}

	// 3. Expired key reclamation across ReplayCache + Postgres.
	rc := httpadapter.NewReplayCache(128)
	expHash := db.CanonicalRequestHashSKU("sku-exp")
	t0 := time.Now()
	firstExpJSON, e1 := batcher.Submit(ctx, "batch-exp-key", expHash, "sku-exp", 0.1, false, "", "c-exp-1")
	if e1 != nil {
		t.Fatalf("exp initial failed: %v", e1)
	}
	rc.Put("batch-exp-key", expHash, firstExpJSON, t0.Add(100*time.Millisecond).UnixNano())
	time.Sleep(160 * time.Millisecond)

	if _, hit, _ := rc.Lookup("batch-exp-key", expHash, time.Now().UnixNano()); hit {
		t.Fatalf("expected ReplayCache miss after TTL expiry")
	}
	secondExpJSON, e2 := batcher.Submit(ctx, "batch-exp-key", expHash, "sku-exp", 60.0, false, "", "c-exp-2")
	if e2 != nil || secondExpJSON == firstExpJSON {
		t.Fatalf("expected reclaimed new order after expiry, got %q (prev %q) err=%v", secondExpJSON, firstExpJSON, e2)
	}

	// 4. Graceful shutdown drains queued items before Stop() returns.
	var drainWG sync.WaitGroup
	var drainResp string
	var drainErr error
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		drainResp, drainErr = batcher.Submit(ctx, "batch-drain-key", db.CanonicalRequestHashSKU("sku-drain"), "sku-drain", 60.0, false, "", "c-drain")
	}()
	time.Sleep(2 * time.Millisecond)
	if stopErr := batcher.Stop(ctx); stopErr != nil {
		t.Fatalf("batcher.Stop: %v", stopErr)
	}
	drainWG.Wait()
	if drainErr != nil || drainResp == "" {
		t.Fatalf("expected queued item to commit before Stop returned, got resp=%q err=%v", drainResp, drainErr)
	}

	cnt, err := db.SessionScope(ctx, engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (int64, error) {
		var n int64
		qErr := tx.QueryRow(c, "SELECT COUNT(*) FROM example_http_orders").Scan(&n)
		return n, qErr
	})
	// Expected unique committed orders: dup (1) + winner (1) + sibling (1) + intra-conflict winner (1) + exp initial (1) + exp reclaimed (1) + drain (1) = 7
	if err != nil || cnt != 7 {
		t.Fatalf("expected 7 unique orders in example_http_orders, got %d (err=%v)", cnt, err)
	}
}

func TestDataStreamingCheckpointsAndMailDeliveryQueue(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()

	// 1. Streaming batches via server-side cursor
	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, `DROP TABLE IF EXISTS it_go_stream_rows;
			CREATE TABLE it_go_stream_rows (id INTEGER PRIMARY KEY)`)
		if e != nil {
			return struct{}{}, e
		}
		rows := make([][]any, 120)
		for i := 1; i <= 120; i++ {
			rows[i-1] = []any{i}
		}
		_, e = db.CopyRecordsPostgres(c, tx, "it_go_stream_rows", []string{"id"}, rows, "")
		return struct{}{}, e
	})
	if err != nil {
		t.Fatalf("setup stream table: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.SessionScope(context.Background(), engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			_, e := tx.Exec(c, "DROP TABLE IF EXISTS it_go_stream_rows")
			return struct{}{}, e
		})
	})

	var streamedCount int
	var batchCount int
	_, err = db.SessionScope(ctx, engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		return struct{}{}, data.StreamBatches(c, tx, "SELECT id FROM it_go_stream_rows ORDER BY id", nil, 50,
			func(rows pgx.Rows) (int, error) {
				var id int
				return id, rows.Scan(&id)
			},
			func(batch []int) error {
				batchCount++
				streamedCount += len(batch)
				return nil
			},
		)
	})
	if err != nil || streamedCount != 120 || batchCount != 3 {
		t.Fatalf("StreamBatches: count=%d batches=%d err=%v", streamedCount, batchCount, err)
	}

	// 2. PostgresCheckpointStore
	cpStore, _ := data.NewPostgresCheckpointStore(engine, nil)
	if _, err := cpStore.Save(ctx, "it-go-job", map[string]any{"offset": 120}); err != nil {
		t.Fatalf("cpStore.Save: %v", err)
	}
	cp, err := cpStore.Load(ctx, "it-go-job")
	if err != nil || cp == nil {
		t.Fatalf("cpStore.Load: %#v err=%v", cp, err)
	}
	_ = cpStore.Clear(ctx, "it-go-job")

	// 3. PostgresSuppressionStore + MailDeliveryQueue + OutboxRelay + Mailpit
	suppStore, _ := mail.NewPostgresSuppressionStore(engine, nil)
	_ = suppStore.Unsuppress(ctx, "live-delivery@example.com")

	smtpHost := os.Getenv("ARGUS_TEST_SMTP_HOST")
	if smtpHost == "" {
		smtpHost = "localhost"
	}
	smtpPort := 1025
	if raw := os.Getenv("ARGUS_TEST_SMTP_PORT"); raw != "" {
		if p, pErr := strconv.Atoi(raw); pErr == nil {
			smtpPort = p
		}
	}
	smtpCfg := mail.DefaultSmtpSettings(smtpHost, smtpPort)
	smtpCfg.StartTLS = false
	transport, _ := mail.NewSmtpTransport(smtpCfg, "it-queue-smtp", nil, nil)
	if err := transport.Start(ctx); err != nil {
		t.Fatalf("transport.Start: %v", err)
	}
	defer func() { _ = transport.Stop(context.Background()) }()

	sender, _ := mail.NewMailSender(transport, mail.MailSenderConfig{SuppressionStore: suppStore})
	queue := mail.NewMailDeliveryQueue(db.NewOutboxWriter(nil), sender, "")
	relay, _ := db.NewOutboxRelay(engine, db.OutboxRelayConfig{Name: "it-mail-relay", BatchSize: 10})
	_ = queue.RegisterWithRelay(relay)

	_, _ = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, "TRUNCATE TABLE argus_outbox_events RESTART IDENTITY")
		if e != nil {
			return struct{}{}, e
		}
		from, _ := mail.NewEmailAddress("noreply@argus.local", nil)
		to, _ := mail.NewEmailAddress("live-delivery@example.com", nil)
		body := "Queued delivery"
		_, e = queue.EnqueueEmail(c, tx, mail.EmailMessageData{
			Sender:   from,
			To:       []mail.EmailAddress{to},
			Subject:  "Outbox Email",
			TextBody: &body,
		}, 3, nil)
		return struct{}{}, e
	})

	processed, err := relay.ProcessOnce(ctx)
	if err != nil || processed != 1 {
		t.Fatalf("relay.ProcessOnce: processed=%d err=%v", processed, err)
	}
}
