package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/data"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/TheGoodDevil00/argus-forge/go/db/migrations"
	"github.com/TheGoodDevil00/argus-forge/go/examples/httpadapter"
	"github.com/TheGoodDevil00/argus-forge/go/mail"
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
	body := "Hello from Go integration test"
	res, err := sender.Send(ctx, mail.EmailMessageData{
		Sender:   from,
		To:       []mail.EmailAddress{to},
		Subject:  "Argus Forge Go Integration",
		TextBody: &body,
	})
	if err != nil || !res.Sent || res.MessageID == nil {
		t.Fatalf("sender.Send failed: res=%#v err=%v", res, err)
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
