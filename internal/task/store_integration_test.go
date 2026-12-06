//go:build integration

package task_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"cronos/internal/task"
)

// extensionLockKey serializes CREATE EXTENSION across test packages (single-bigint form).
const extensionLockKey int64 = 0x63726f6e6f735f78 // "cronos_x"

// testTimeout bounds every integration test's Datastore work.
const testTimeout = 2 * time.Minute

var store task.Store

// newTestDB returns a pool whose search_path is a fresh schema built from the repository
// migration, and the connection config for opening further pools or connections on it.
// It skips when DATABASE_URL is unset.
func newTestDB(t *testing.T) (*sql.DB, *pgx.ConnConfig) {
	t.Helper()
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL not set, skipping integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()

	adminCfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("parse DATABASE_URL: %v", err)
	}
	admin := stdlib.OpenDB(*adminCfg)
	t.Cleanup(func() { _ = admin.Close() })

	tx, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin extension tx: %v", err)
	}
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", extensionLockKey); err != nil {
		t.Fatalf("extension lock: %v", err)
	}
	if _, err = tx.ExecContext(ctx, `CREATE EXTENSION IF NOT EXISTS "uuid-ossp" SCHEMA public`); err != nil {
		t.Fatalf("create extension: %v", err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatalf("commit extension tx: %v", err)
	}

	for setting, want := range map[string]string{"server_encoding": "UTF8", "default_transaction_isolation": "read committed"} {
		var got string
		if err = admin.QueryRowContext(ctx, "SHOW "+setting).Scan(&got); err != nil {
			t.Fatalf("SHOW %s: %v", setting, err)
		}
		if got != want {
			t.Fatalf("Datastore %s = %q, want %q (the store's preconditions assume it)", setting, got, want)
		}
	}

	var suffix [8]byte
	_, _ = rand.Read(suffix[:])
	schema := "cronos_test_" + hex.EncodeToString(suffix[:])
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.ExecContext(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		if _, err = admin.ExecContext(dropCtx, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
	})

	cfg := adminCfg.Copy()
	cfg.RuntimeParams["search_path"] = schema + ",public"
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() }) // registered after the drop, so it runs before it

	migration, err := os.ReadFile("../../migrations/001_initial_schema_up.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	if _, err := db.ExecContext(ctx, string(migration)); err != nil {
		t.Fatalf("apply migration: %v", err)
	}
	return db, cfg
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// newUUID returns a random version-4 UUID in canonical text form.
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// seedTask inserts one Workflow and one Pending Task with plain SQL, commits them and
// returns the Task id.
func seedTask(ctx context.Context, t *testing.T, db *sql.DB) (taskID string) {
	t.Helper()
	var workflowID string
	if err := db.QueryRowContext(ctx, `INSERT INTO workflows (idempotency_key) VALUES ($1) RETURNING id`, newUUID()).Scan(&workflowID); err != nil {
		t.Fatalf("seed workflow: %v", err)
	}
	if err := db.QueryRowContext(ctx, `INSERT INTO tasks (workflow_id, name, payload) VALUES ($1, $2, '{}') RETURNING id`, workflowID, "seed").Scan(&taskID); err != nil {
		t.Fatalf("seed task: %v", err)
	}
	return taskID
}

func readState(ctx context.Context, t *testing.T, db *sql.DB, taskID string) string {
	t.Helper()
	var state string
	if err := db.QueryRowContext(ctx, `SELECT state FROM tasks WHERE id = $1`, taskID).Scan(&state); err != nil {
		t.Fatalf("read state: %v", err)
	}
	return state
}

// rowText returns the whole tasks row as text, for unchanged-row checks.
func rowText(ctx context.Context, t *testing.T, db *sql.DB, taskID string, without ...string) string {
	t.Helper()
	// Build "to_jsonb(t) - $2 - $3 ..." with parameters for the removed keys.
	var query strings.Builder
	query.WriteString(`SELECT (to_jsonb(t)`)
	args := make([]any, 0, 1+len(without))
	args = append(args, taskID)
	for i, key := range without {
		fmt.Fprintf(&query, " - $%d::text", i+2)
		args = append(args, key)
	}
	query.WriteString(`)::text FROM tasks t WHERE id = $1`)
	var s string
	if err := db.QueryRowContext(ctx, query.String(), args...).Scan(&s); err != nil {
		t.Fatalf("read row: %v", err)
	}
	return s
}

func TestTransition_Applied(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)

	t.Run("caller transaction: updated_at is that transaction's now()", func(t *testing.T) {
		id := seedTask(ctx, t, db)
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		if err := store.Transition(ctx, tx, id, task.StatePending, task.StateEligible); err != nil {
			t.Fatalf("Transition() = %v", err)
		}
		var updated, now time.Time
		var state string
		if err := tx.QueryRowContext(ctx, `SELECT state, updated_at, now() FROM tasks WHERE id = $1`, id).Scan(&state, &updated, &now); err != nil {
			t.Fatalf("read in tx: %v", err)
		}
		if state != "Eligible" || !updated.Equal(now) {
			t.Errorf("state, updated_at = %s, %v; want Eligible, %v", state, updated, now)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	})

	t.Run("pool: updated_at is not earlier than a prior now(), and advances past created_at", func(t *testing.T) {
		id := seedTask(ctx, t, db)
		var before time.Time
		if err := db.QueryRowContext(ctx, `SELECT now()`).Scan(&before); err != nil {
			t.Fatalf("read now: %v", err)
		}
		if err := store.Transition(ctx, db, id, task.StatePending, task.StateEligible); err != nil {
			t.Fatalf("Transition() = %v", err)
		}
		var created, updated time.Time
		var state string
		if err := db.QueryRowContext(ctx, `SELECT state, created_at, updated_at FROM tasks WHERE id = $1`, id).Scan(&state, &created, &updated); err != nil {
			t.Fatalf("read: %v", err)
		}
		if state != "Eligible" {
			t.Errorf("state = %s, want Eligible", state)
		}
		if updated.Before(before) {
			t.Errorf("updated_at %v is earlier than now() %v read before the call", updated, before)
		}
		if !updated.After(created) {
			t.Errorf("updated_at %v does not advance past created_at %v", updated, created)
		}
	})

	t.Run("Pending to Failed", func(t *testing.T) {
		id := seedTask(ctx, t, db)
		if err := store.Transition(ctx, db, id, task.StatePending, task.StateFailed); err != nil {
			t.Fatalf("Transition() = %v", err)
		}
		if got := readState(ctx, t, db, id); got != "Failed" {
			t.Errorf("state = %s, want Failed", got)
		}
	})
}

func TestTransition_RefusedAndConflict(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)

	t.Run("state conflict", func(t *testing.T) {
		id := seedTask(ctx, t, db)
		if _, err := db.ExecContext(ctx, `UPDATE tasks SET state = 'Eligible' WHERE id = $1`, id); err != nil {
			t.Fatalf("set Eligible: %v", err)
		}
		before := rowText(ctx, t, db, id)
		if err := store.Transition(ctx, db, id, task.StatePending, task.StateEligible); !errors.Is(err, task.ErrStateConflict) {
			t.Errorf("Transition() = %v, want ErrStateConflict", err)
		}
		if after := rowText(ctx, t, db, id); after != before {
			t.Errorf("row changed:\nbefore %s\nafter  %s", before, after)
		}
	})

	refusals := []struct {
		from, to task.State
		want     error
	}{
		{task.StatePending, task.StateSucceeded, task.ErrInvalidTransition},
		{task.StateSucceeded, task.StatePending, task.ErrTerminalState},
		{"Bogus", task.StateEligible, task.ErrUnknownState},
		{task.StateEligible, task.StateClaimed, task.ErrLeaseBoundTransition},
		{task.StateClaimed, task.StateSucceeded, task.ErrLeaseBoundTransition},
		{task.StateClaimed, task.StateFailed, task.ErrLeaseBoundTransition},
		{task.StateClaimed, task.StateEligible, task.ErrLeaseBoundTransition},
	}
	for _, r := range refusals {
		t.Run(fmt.Sprintf("refused %s->%s", r.from, r.to), func(t *testing.T) {
			// Refusals never reach the Datastore, so the stored state is irrelevant: the row
			// is compared exactly as seeded.
			id := seedTask(ctx, t, db)
			before := rowText(ctx, t, db, id)
			if err := store.Transition(ctx, db, id, r.from, r.to); !errors.Is(err, r.want) {
				t.Errorf("Transition() = %v, want %v", err, r.want)
			}
			if after := rowText(ctx, t, db, id); after != before {
				t.Errorf("row changed:\nbefore %s\nafter  %s", before, after)
			}
		})
	}

	t.Run("unknown task id", func(t *testing.T) {
		if err := store.Transition(ctx, db, newUUID(), task.StatePending, task.StateEligible); !errors.Is(err, task.ErrNotFound) {
			t.Errorf("Transition() = %v, want ErrNotFound", err)
		}
	})

	t.Run("malformed task id is a Datastore failure", func(t *testing.T) {
		err := store.Transition(ctx, db, "not-a-uuid", task.StatePending, task.StateEligible)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "22P02" {
			t.Errorf("Transition() = %v, want SQLSTATE 22P02", err)
		}
		for _, sentinel := range []error{task.ErrNotFound, task.ErrStateConflict, task.ErrLeaseBoundTransition} {
			if errors.Is(err, sentinel) {
				t.Errorf("errors.Is(err, %v) = true, want a Datastore failure", sentinel)
			}
		}
	})
}

func TestTransition_ChangesOnlyStateAndUpdatedAt(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	for _, to := range []task.State{task.StateEligible, task.StateFailed} {
		t.Run(string(to), func(t *testing.T) {
			id := seedTask(ctx, t, db)
			if _, err := db.ExecContext(ctx, `
				UPDATE tasks SET payload = '{"p": 1}', result_payload = '{"r": 2}', attempt_count = 3,
				       worker_id = 'worker-1', lease_token = $2, expires_at = now() + interval '1 minute',
				       next_eligible_at = now() + interval '1 hour'
				WHERE id = $1`, id, newUUID()); err != nil {
				t.Fatalf("populate: %v", err)
			}
			before := rowText(ctx, t, db, id, "state", "updated_at")
			if err := store.Transition(ctx, db, id, task.StatePending, to); err != nil {
				t.Fatalf("Transition() = %v", err)
			}
			if after := rowText(ctx, t, db, id, "state", "updated_at"); after != before {
				t.Errorf("columns other than state and updated_at changed:\nbefore %s\nafter  %s", before, after)
			}
			if got := readState(ctx, t, db, id); got != string(to) {
				t.Errorf("state = %s, want %s", got, to)
			}
		})
	}
}

// listen opens a dedicated connection listening on task_eligible.
func listen(ctx context.Context, t *testing.T, cfg *pgx.ConnConfig) *pgx.Conn {
	t.Helper()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect listener: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	if _, err := conn.Exec(ctx, "LISTEN task_eligible"); err != nil {
		t.Fatalf("LISTEN: %v", err)
	}
	return conn
}

// sendSentinel commits a task_eligible notification carrying this test's sentinel.
func sendSentinel(ctx context.Context, t *testing.T, db *sql.DB, sentinel string) {
	t.Helper()
	if _, err := db.ExecContext(ctx, `SELECT pg_notify('task_eligible', $1)`, sentinel); err != nil {
		t.Fatalf("send sentinel: %v", err)
	}
}

// drainUntilSentinel reads notifications until sentinel arrives and returns how many
// carried one of ownIDs. Notifications from other tests are ignored.
func drainUntilSentinel(ctx context.Context, t *testing.T, conn *pgx.Conn, sentinel string, ownIDs map[string]bool) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	own := 0
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			t.Fatalf("wait for notification (sentinel not received): %v", err)
		}
		if n.Channel != "task_eligible" {
			continue
		}
		if n.Payload == sentinel {
			return own
		}
		if ownIDs[n.Payload] {
			own++
		}
	}
}

func TestTransition_Notifications(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	listener := listen(ctx, t, cfg)

	check := func(t *testing.T, id string, want int) {
		t.Helper()
		sentinel := newUUID()
		sendSentinel(ctx, t, db, sentinel)
		if got := drainUntilSentinel(ctx, t, listener, sentinel, map[string]bool{id: true}); got != want {
			t.Errorf("notifications for %s = %d, want %d", id, got, want)
		}
	}

	t.Run("Pending to Eligible on the pool notifies once with the Task id", func(t *testing.T) {
		id := seedTask(ctx, t, db)
		if err := store.Transition(ctx, db, id, task.StatePending, task.StateEligible); err != nil {
			t.Fatalf("Transition() = %v", err)
		}
		check(t, id, 1)
	})

	t.Run("Pending to Failed does not notify", func(t *testing.T) {
		id := seedTask(ctx, t, db)
		if err := store.Transition(ctx, db, id, task.StatePending, task.StateFailed); err != nil {
			t.Fatalf("Transition() = %v", err)
		}
		check(t, id, 0)
	})

	t.Run("rolled-back caller transaction does not notify", func(t *testing.T) {
		id := seedTask(ctx, t, db)
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if err := store.Transition(ctx, tx, id, task.StatePending, task.StateEligible); err != nil {
			t.Fatalf("Transition() = %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
		check(t, id, 0)
		if got := readState(ctx, t, db, id); got != "Pending" {
			t.Errorf("state = %s, want Pending", got)
		}
	})

	t.Run("committed caller transaction notifies only after commit", func(t *testing.T) {
		id := seedTask(ctx, t, db)
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		if err := store.Transition(ctx, tx, id, task.StatePending, task.StateEligible); err != nil {
			t.Fatalf("Transition() = %v", err)
		}
		check(t, id, 0) // still uncommitted
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		check(t, id, 1)
	})
}

func TestTransition_ConcurrentCompareAndSet(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	listener := listen(ctx, t, cfg)
	id := seedTask(ctx, t, db)

	const racers = 20
	db.SetMaxOpenConns(racers + 5)
	acquireCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conns := make([]*sql.Conn, 0, racers)
	t.Cleanup(func() {
		for _, c := range conns {
			_ = c.Close()
		}
	})
	for len(conns) < racers {
		c, err := db.Conn(acquireCtx)
		if err != nil {
			t.Fatalf("connection budget exhausted: got %d of %d: %v", len(conns), racers, err)
		}
		conns = append(conns, c)
	}

	errs := make([]error, racers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range racers {
		wg.Go(func() {
			<-start
			errs[i] = store.Transition(ctx, conns[i], id, task.StatePending, task.StateEligible)
		})
	}
	close(start)
	wg.Wait()

	applied, conflicts := 0, 0
	for i, err := range errs {
		switch {
		case err == nil:
			applied++
		case errors.Is(err, task.ErrStateConflict):
			conflicts++
		default:
			t.Errorf("racer %d: Transition() = %v, want nil or ErrStateConflict", i, err)
		}
	}
	if applied != 1 || conflicts != racers-1 {
		t.Errorf("applied = %d, conflicts = %d, want 1 and %d", applied, conflicts, racers-1)
	}

	sentinel := newUUID()
	sendSentinel(ctx, t, db, sentinel)
	if got := drainUntilSentinel(ctx, t, listener, sentinel, map[string]bool{id: true}); got != 1 {
		t.Errorf("notifications = %d, want exactly 1", got)
	}
}
