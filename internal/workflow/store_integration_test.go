//go:build integration

package workflow_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"cronos/internal/task"
	"cronos/internal/workflow"
)

// extensionLockKey serializes CREATE EXTENSION across test packages (single-bigint form).
const extensionLockKey int64 = 0x63726f6e6f735f78 // "cronos_x"

// faultLockClass is the first key of the two-int4 advisory lock the pause trigger waits on.
const faultLockClass int32 = 900_009

// testTimeout bounds every integration test's Datastore work.
const testTimeout = 2 * time.Minute

var store workflow.Store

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

type rowCounts struct {
	workflows, tasks, edges int
}

// countAll counts every row in the test schema.
func countAll(ctx context.Context, t *testing.T, db *sql.DB) rowCounts {
	t.Helper()
	var c rowCounts
	err := db.QueryRowContext(ctx,
		`SELECT (SELECT count(*) FROM workflows), (SELECT count(*) FROM tasks), (SELECT count(*) FROM task_edges)`,
	).Scan(&c.workflows, &c.tasks, &c.edges)
	if err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return c
}

// countByKey counts the rows that belong to the Workflow with idempotency key key.
func countByKey(ctx context.Context, t *testing.T, db *sql.DB, key string) rowCounts {
	t.Helper()
	var c rowCounts
	err := db.QueryRowContext(ctx, `
		SELECT (SELECT count(*) FROM workflows WHERE idempotency_key = $1),
		       (SELECT count(*) FROM tasks t JOIN workflows w ON w.id = t.workflow_id WHERE w.idempotency_key = $1),
		       (SELECT count(*) FROM task_edges e JOIN tasks t ON t.id = e.dependent_id
		            JOIN workflows w ON w.id = t.workflow_id WHERE w.idempotency_key = $1)`, key,
	).Scan(&c.workflows, &c.tasks, &c.edges)
	if err != nil {
		t.Fatalf("count rows by key: %v", err)
	}
	return c
}

func assertCounts(t *testing.T, got, want rowCounts) {
	t.Helper()
	if got != want {
		t.Errorf("rows (workflows, tasks, edges) = %+v, want %+v", got, want)
	}
}

func assertNoStoreSentinel(t *testing.T, err error) {
	t.Helper()
	for _, sentinel := range []error{workflow.ErrNotFound, workflow.ErrDuplicateIdempotencyKey, workflow.ErrInvalidInput} {
		if errors.Is(err, sentinel) {
			t.Errorf("errors.Is(err, %v) = true, want a Datastore failure; err = %v", sentinel, err)
		}
	}
}

// assertInjectedFault checks that err is the fault trigger's P0001, proving the fault fired.
func assertInjectedFault(t *testing.T, err error) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "P0001" || pgErr.Message != "injected fault" {
		t.Fatalf("err = %v, want the injected P0001 fault", err)
	}
	assertNoStoreSentinel(t, err)
}

func newTask(id string, prereqs ...string) workflow.NewTask {
	return workflow.NewTask{TaskDefinition: workflow.TaskDefinition{ID: id, Prerequisites: prereqs}}
}

// definitions returns the TaskDefinitions of in, for ValidateGraph.
func definitions(in workflow.NewWorkflow) []workflow.TaskDefinition {
	defs := make([]workflow.TaskDefinition, len(in.Tasks))
	for i := range in.Tasks {
		defs[i] = in.Tasks[i].TaskDefinition
	}
	return defs
}

// mustValidate runs the caller precondition, ValidateGraph.
func mustValidate(t *testing.T, in workflow.NewWorkflow) {
	t.Helper()
	if err := workflow.ValidateGraph(definitions(in)); err != nil {
		t.Fatalf("ValidateGraph: %v", err)
	}
}

// parallelChains builds n Tasks as n/length chains of length Tasks each. Edges: n - n/length.
func parallelChains(key string, n, length int) workflow.NewWorkflow {
	in := workflow.NewWorkflow{IdempotencyKey: key, Tasks: make([]workflow.NewTask, n)}
	for i := range n {
		chain, pos := i/length, i%length
		id := fmt.Sprintf("c%d-%d", chain, pos)
		if pos == 0 {
			in.Tasks[i] = newTask(id)
		} else {
			in.Tasks[i] = newTask(id, fmt.Sprintf("c%d-%d", chain, pos-1))
		}
	}
	return in
}

// fanIn builds n-1 independent Tasks and one Task depending on all of them. Edges: n - 1.
func fanIn(key string, n int) workflow.NewWorkflow {
	in := workflow.NewWorkflow{IdempotencyKey: key, Tasks: make([]workflow.NewTask, n)}
	prereqs := make([]string, 0, n-1)
	for i := range n - 1 {
		id := fmt.Sprintf("t%d", i)
		in.Tasks[i] = newTask(id)
		prereqs = append(prereqs, id)
	}
	in.Tasks[n-1] = newTask("sink", prereqs...)
	return in
}

// denseLayers builds 10 layers of 1,000 Tasks; each Task in layers 2..10 depends on
// 10 distinct Tasks of the previous layer. Tasks: 10,000; edges: 90,000.
func denseLayers(key string) workflow.NewWorkflow {
	const layers, width, fan = 10, 1000, 10
	in := workflow.NewWorkflow{IdempotencyKey: key, Tasks: make([]workflow.NewTask, 0, layers*width)}
	for l := range layers {
		for j := range width {
			id := fmt.Sprintf("L%d-%d", l, j)
			if l == 0 {
				in.Tasks = append(in.Tasks, newTask(id))
				continue
			}
			prereqs := make([]string, fan)
			for k := range fan {
				prereqs[k] = fmt.Sprintf("L%d-%d", l-1, (j+k)%width)
			}
			in.Tasks = append(in.Tasks, newTask(id, prereqs...))
		}
	}
	return in
}

// jsonEqual reports whether a and b hold equivalent JSON values.
func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		t.Fatalf("unmarshal %q: %v", a, err)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		t.Fatalf("unmarshal %q: %v", b, err)
	}
	return reflect.DeepEqual(va, vb)
}

// --- US-1: insertion ---

// assertStoredTasks checks that the stored Tasks are freshly inserted and carry in's payloads.
func assertStoredTasks(ctx context.Context, t *testing.T, db *sql.DB, in workflow.NewWorkflow) {
	t.Helper()
	rows, err := db.QueryContext(ctx, `
		SELECT name, state, attempt_count,
		       worker_id IS NULL AND lease_token IS NULL AND expires_at IS NULL
		           AND next_eligible_at IS NULL AND result_payload IS NULL,
		       payload::text
		FROM tasks ORDER BY name`)
	if err != nil {
		t.Fatalf("read tasks: %v", err)
	}
	defer rows.Close()
	i := 0
	for rows.Next() {
		var name, state, payload string
		var attempts int
		var nullsAbsent bool
		if err = rows.Scan(&name, &state, &attempts, &nullsAbsent, &payload); err != nil {
			t.Fatalf("scan task: %v", err)
		}
		if name != in.Tasks[i].ID || state != "Pending" || attempts != 0 || !nullsAbsent {
			t.Errorf("task row %d = (%q, %q, %d, nulls %v), want (%q, Pending, 0, nulls true)", i, name, state, attempts, nullsAbsent, in.Tasks[i].ID)
		}
		if !jsonEqual(t, []byte(payload), in.Tasks[i].Payload) {
			t.Errorf("task %q payload = %s, want JSON-equivalent to %s", name, payload, in.Tasks[i].Payload)
		}
		i++
	}
	if err = rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	if i != len(in.Tasks) {
		t.Fatalf("tasks = %d, want %d", i, len(in.Tasks))
	}
}

// assertSingleEdge checks that the only stored edge runs from prereq to dependent.
func assertSingleEdge(ctx context.Context, t *testing.T, db *sql.DB, prereq, dependent string) {
	t.Helper()
	var gotPrereq, gotDependent string
	err := db.QueryRowContext(ctx, `
		SELECT p.name, d.name FROM task_edges e
		JOIN tasks p ON p.id = e.prereq_id JOIN tasks d ON d.id = e.dependent_id`).Scan(&gotPrereq, &gotDependent)
	if err != nil {
		t.Fatalf("read edge: %v", err)
	}
	if gotPrereq != prereq || gotDependent != dependent {
		t.Errorf("edge = %s -> %s, want %s -> %s", gotPrereq, gotDependent, prereq, dependent)
	}
}

func TestInsert_PersistsWorkflowTasksAndEdges(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	key := newUUID()
	in := workflow.NewWorkflow{IdempotencyKey: key, Tasks: []workflow.NewTask{
		{TaskDefinition: workflow.TaskDefinition{ID: "A"}, Payload: json.RawMessage(`{"cmd": "a", "n": [1, 2]}`)},
		{TaskDefinition: workflow.TaskDefinition{ID: "B", Prerequisites: []string{"A"}}, Payload: json.RawMessage(`{"cmd":"b"}`)},
	}}
	mustValidate(t, in)

	wf, err := store.Insert(ctx, db, in)
	if err != nil {
		t.Fatalf("Insert() = %v", err)
	}

	var status string
	if err = db.QueryRowContext(ctx, `SELECT status FROM workflows WHERE idempotency_key = $1`, key).Scan(&status); err != nil {
		t.Fatalf("read workflow: %v", err)
	}
	if status != "Pending" {
		t.Errorf("status = %q, want Pending", status)
	}

	assertStoredTasks(ctx, t, db, in)
	assertSingleEdge(ctx, t, db, "A", "B")
	assertCounts(t, countAll(ctx, t, db), rowCounts{1, 2, 1})

	read, err := store.GetByID(ctx, db, wf.ID)
	if err != nil {
		t.Fatalf("GetByID() = %v", err)
	}
	if !reflect.DeepEqual(wf, read) {
		t.Errorf("Insert() returned %+v, but the stored rows read back as %+v", wf, read)
	}
	if wf.IdempotencyKey != key || wf.Status != workflow.StatusPending || len(wf.Tasks) != 2 {
		t.Errorf("returned Workflow = %+v, want key %s, Pending, 2 Tasks", wf, key)
	}
}

func TestInsert_Payloads(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	in := workflow.NewWorkflow{IdempotencyKey: newUUID(), Tasks: []workflow.NewTask{
		{TaskDefinition: workflow.TaskDefinition{ID: "absent"}},
		{TaskDefinition: workflow.TaskDefinition{ID: "null"}, Payload: json.RawMessage(`null`)},
		{TaskDefinition: workflow.TaskDefinition{ID: "array"}, Payload: json.RawMessage(`[1, "two", {"three": 3}]`)},
		{TaskDefinition: workflow.TaskDefinition{ID: "scalar"}, Payload: json.RawMessage(`42`)},
	}}

	wf, err := store.Insert(ctx, db, in)
	if err != nil {
		t.Fatalf("Insert() = %v", err)
	}
	want := map[string]string{"absent": `{}`, "null": `null`, "array": `[1, "two", {"three": 3}]`, "scalar": `42`}
	for _, tk := range wf.Tasks {
		if !jsonEqual(t, tk.Payload, []byte(want[tk.Name])) {
			t.Errorf("task %q payload = %s, want %s", tk.Name, tk.Payload, want[tk.Name])
		}
	}
	var absent string
	if err := db.QueryRowContext(ctx, `SELECT payload::text FROM tasks WHERE name = 'absent'`).Scan(&absent); err != nil {
		t.Fatalf("read payload: %v", err)
	}
	if absent != "{}" {
		t.Errorf("absent payload stored as %q, want {}", absent)
	}
}

func TestInsert_EdgeCases(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)

	t.Run("single Task, zero edges", func(t *testing.T) {
		key := newUUID()
		if _, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: key, Tasks: []workflow.NewTask{newTask("only")}}); err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{1, 1, 0})
	})

	t.Run("empty-string identifier", func(t *testing.T) {
		key := newUUID()
		wf, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: key, Tasks: []workflow.NewTask{newTask(""), newTask("x", "")}})
		if err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		read, err := store.GetByID(ctx, db, wf.ID)
		if err != nil {
			t.Fatalf("GetByID() = %v", err)
		}
		if len(read.Tasks) != 2 || read.Tasks[0].Name != "" || read.Tasks[1].Name != "x" {
			t.Errorf("Task names = %+v, want [\"\" \"x\"]", read.Tasks)
		}
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{1, 2, 1})
	})

	t.Run("nil UUID is an ordinary key", func(t *testing.T) {
		const nilUUID = "00000000-0000-0000-0000-000000000000"
		wf, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: nilUUID, Tasks: []workflow.NewTask{newTask("a")}})
		if err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		if wf.IdempotencyKey != nilUUID {
			t.Errorf("key = %q, want %q", wf.IdempotencyKey, nilUUID)
		}
		if _, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: nilUUID, Tasks: []workflow.NewTask{newTask("b")}}); !errors.Is(err, workflow.ErrDuplicateIdempotencyKey) {
			t.Errorf("second Insert() = %v, want ErrDuplicateIdempotencyKey", err)
		}
	})
}

func TestInsert_CallerTransaction(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)

	t.Run("rollback leaves nothing", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		key := newUUID()
		if _, err := store.Insert(ctx, tx, parallelChains(key, 10, 5)); err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{})
	})

	t.Run("commit makes all rows visible together", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		key := newUUID()
		if _, err := store.Insert(ctx, tx, parallelChains(key, 10, 5)); err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{})
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{1, 10, 8})
	})
}

// installFaultTrigger creates, in the test schema only, the fault_config table, the fault
// function and BEFORE INSERT triggers on tasks and task_edges. Markers:
//   - __fault_task__ raises when that Task row is inserted;
//   - __fault_edge__ raises when an edge touching that Task is inserted;
//   - __fault_pause__ waits on pg_advisory_xact_lock(faultLockClass, fault_config.pause_lock_key).
func installFaultTrigger(ctx context.Context, t *testing.T, db *sql.DB) {
	t.Helper()
	ddl := fmt.Sprintf(`
CREATE TABLE fault_config (pause_lock_key int);
CREATE FUNCTION fault_inject() RETURNS trigger LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    IF TG_TABLE_NAME = 'tasks' THEN
        IF NEW.name = '__fault_task__' THEN
            RAISE EXCEPTION 'injected fault';
        ELSIF NEW.name = '__fault_pause__' THEN
            PERFORM pg_advisory_xact_lock(%d, (SELECT pause_lock_key FROM fault_config LIMIT 1));
        END IF;
    ELSIF EXISTS (SELECT 1 FROM tasks
                  WHERE id IN (NEW.prereq_id, NEW.dependent_id) AND name = '__fault_edge__') THEN
        RAISE EXCEPTION 'injected fault';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER fault_tasks BEFORE INSERT ON tasks FOR EACH ROW EXECUTE FUNCTION fault_inject();
CREATE TRIGGER fault_edges BEFORE INSERT ON task_edges FOR EACH ROW EXECUTE FUNCTION fault_inject();
`, faultLockClass)
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("install fault trigger: %v", err)
	}
}

// setPauseKey draws a random positive int4 lock key for this test and stores it in fault_config.
func setPauseKey(ctx context.Context, t *testing.T, db *sql.DB) int32 {
	t.Helper()
	n, err := rand.Int(rand.Reader, big.NewInt(1<<31-1))
	if err != nil {
		t.Fatalf("draw pause key: %v", err)
	}
	key := int32(n.Int64()) + 1
	if _, err := db.ExecContext(ctx, `DELETE FROM fault_config`); err != nil {
		t.Fatalf("clear fault_config: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO fault_config (pause_lock_key) VALUES ($1)`, key); err != nil {
		t.Fatalf("store pause key: %v", err)
	}
	return key
}

// waitForPauseWaiter returns once a session is waiting on this test's pause lock.
func waitForPauseWaiter(ctx context.Context, t *testing.T, db *sql.DB, key int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		var waiters int
		err := db.QueryRowContext(ctx, `
			SELECT count(*) FROM pg_locks
			WHERE locktype = 'advisory' AND NOT granted
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			  AND classid = $1 AND objid = $2 AND objsubid = 2`, int64(faultLockClass), int64(key)).Scan(&waiters)
		if err != nil {
			t.Fatalf("poll pg_locks (no waiter observed): %v", err)
		}
		if waiters >= 1 {
			return
		}
	}
}

// holdPauseLock takes the pause lock on a dedicated connection and returns its release func.
func holdPauseLock(ctx context.Context, t *testing.T, db *sql.DB, key int32) func() {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("lock holder conn: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock($1, $2)`, faultLockClass, key); err != nil {
		t.Fatalf("take pause lock: %v", err)
	}
	return func() {
		if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_unlock($1, $2)`, faultLockClass, key); err != nil {
			t.Errorf("release pause lock: %v", err)
		}
		_ = conn.Close()
	}
}

// faultWorkflow is a 5-Task chain t0..t4 whose Task at index i is named marker.
func faultWorkflow(key string, i int, marker string) workflow.NewWorkflow {
	names := []string{"t0", "t1", "t2", "t3", "t4"}
	names[i] = marker
	in := workflow.NewWorkflow{IdempotencyKey: key, Tasks: make([]workflow.NewTask, len(names))}
	for j, name := range names {
		if j == 0 {
			in.Tasks[j] = newTask(name)
		} else {
			in.Tasks[j] = newTask(name, names[j-1])
		}
	}
	return in
}

var faultPlacements = []struct {
	name   string
	index  int
	marker string
}{
	{name: "first Task", index: 0, marker: "__fault_task__"},
	{name: "middle Task", index: 2, marker: "__fault_task__"},
	{name: "last Task", index: 4, marker: "__fault_task__"},
	{name: "edge", index: 2, marker: "__fault_edge__"},
}

func TestInsert_AtomicOnFault(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	installFaultTrigger(ctx, t, db)

	for _, fp := range faultPlacements {
		t.Run("pool/"+fp.name, func(t *testing.T) {
			_, err := store.Insert(ctx, db, faultWorkflow(newUUID(), fp.index, fp.marker))
			assertInjectedFault(t, err)
			assertCounts(t, countAll(ctx, t, db), rowCounts{})
		})

		t.Run("caller transaction/"+fp.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			_, err = store.Insert(ctx, tx, faultWorkflow(newUUID(), fp.index, fp.marker))
			assertInjectedFault(t, err)

			_, err = tx.ExecContext(ctx, "SELECT 1")
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "25P02" {
				t.Errorf("next statement in tx = %v, want SQLSTATE 25P02", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Errorf("Rollback: %v", err)
			}
			assertCounts(t, countAll(ctx, t, db), rowCounts{})
		})
	}

	// Control: the same shape without a marker inserts normally.
	if _, err := store.Insert(ctx, db, faultWorkflow(newUUID(), 0, "t0")); err != nil {
		t.Fatalf("control Insert() = %v", err)
	}
	assertCounts(t, countAll(ctx, t, db), rowCounts{1, 5, 4})
}

// assertCallerTxUnusable checks that, after a cancelled Insert, the caller transaction is
// either aborted (SQLSTATE 25P02) or its connection is gone. pgx closes the connection when a
// query's context ends, and pgx/v5/stdlib then reports driver.ErrBadConn; database/sql reports
// sql.ErrConnDone for a connection it has already discarded.
// [ASSUMPTION]: After cancellation inside a caller transaction, the next statement fails with
// 25P02, driver.ErrBadConn or sql.ErrConnDone, and with nothing else (acm #37).
func assertCallerTxUnusable(ctx context.Context, t *testing.T, tx *sql.Tx) {
	t.Helper()
	_, err := tx.ExecContext(ctx, "SELECT 1")
	t.Logf("next statement after cancellation: %v", err)
	var pgErr *pgconn.PgError
	switch {
	case err == nil:
		t.Errorf("next statement in the cancelled caller transaction succeeded, want it to fail")
	case errors.As(err, &pgErr):
		if pgErr.Code != "25P02" {
			t.Errorf("next statement = SQLSTATE %s (%v), want 25P02 or a closed connection", pgErr.Code, err)
		}
	case errors.Is(err, driver.ErrBadConn), errors.Is(err, sql.ErrConnDone):
		// The connection was closed by the cancellation.
	default:
		t.Errorf("next statement = %v, want SQLSTATE 25P02 or a closed-connection error", err)
	}
}

func TestInsert_AtomicOnCancellation(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	installFaultTrigger(ctx, t, db)

	run := func(t *testing.T, h workflow.DatastoreHandle) error {
		t.Helper()
		key := setPauseKey(ctx, t, db)
		release := holdPauseLock(ctx, t, db, key)
		defer release()

		insertCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		errc := make(chan error, 1)
		go func() {
			_, err := store.Insert(insertCtx, h, faultWorkflow(newUUID(), 2, "__fault_pause__"))
			errc <- err
		}()
		waitForPauseWaiter(ctx, t, db, key)
		cancel()
		return <-errc
	}

	t.Run("pool", func(t *testing.T) {
		err := run(t, db)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Insert() = %v, want context.Canceled", err)
		}
		assertCounts(t, countAll(ctx, t, db), rowCounts{})
	})

	t.Run("caller transaction", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		err = run(t, tx)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Insert() = %v, want context.Canceled", err)
		}
		assertCallerTxUnusable(ctx, t, tx)
		_ = tx.Rollback() // any rollback error is accepted: the connection may already be closed
		assertCounts(t, countAll(ctx, t, db), rowCounts{})
	})
}

func TestInsert_InvalidInputLeavesCallerTransactionUsable(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	withPayload := func(id, payload string) workflow.NewTask {
		return workflow.NewTask{TaskDefinition: workflow.TaskDefinition{ID: id}, Payload: json.RawMessage(payload)}
	}
	classes := []struct {
		name  string
		tasks []workflow.NewTask
	}{
		{name: "no tasks"},
		{name: "duplicate identifier", tasks: []workflow.NewTask{newTask("A"), newTask("A")}},
		{name: "unknown prerequisite", tasks: []workflow.NewTask{newTask("A", "Z")}},
		{name: "repeated prerequisite", tasks: []workflow.NewTask{newTask("A"), newTask("B", "A", "A")}},
		{name: "identifier too long", tasks: []workflow.NewTask{newTask(strings.Repeat("é", 256))}},
		{name: "identifier with NUL", tasks: []workflow.NewTask{newTask("a\x00b")}},
		{name: "identifier invalid UTF-8", tasks: []workflow.NewTask{newTask("a\xffb")}},
		{name: "payload invalid JSON", tasks: []workflow.NewTask{withPayload("P", `{`)}},
		{name: "payload invalid UTF-8", tasks: []workflow.NewTask{withPayload("P", "\"\xff\"")}},
		{name: "payload NUL escape", tasks: []workflow.NewTask{withPayload("P", `"\u0000"`)}},
		{name: "payload unpaired surrogate", tasks: []workflow.NewTask{withPayload("P", `"\ud800"`)}},
		{name: "payload number out of range", tasks: []workflow.NewTask{withPayload("P", `1e131072`)}},
	}
	for _, c := range classes {
		t.Run(c.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			_, err = store.Insert(ctx, tx, workflow.NewWorkflow{IdempotencyKey: newUUID(), Tasks: c.tasks})
			if !errors.Is(err, workflow.ErrInvalidInput) {
				t.Fatalf("Insert() = %v, want ErrInvalidInput", err)
			}
			if _, err := tx.ExecContext(ctx, "SELECT 1"); err != nil {
				t.Errorf("next statement in tx = %v, want success", err)
			}
			if err := tx.Commit(); err != nil {
				t.Errorf("Commit = %v, want success", err)
			}
		})
	}
	assertCounts(t, countAll(ctx, t, db), rowCounts{})

	t.Run("malformed UUID key is a Datastore failure", func(t *testing.T) {
		_, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: "not-a-uuid", Tasks: []workflow.NewTask{newTask("A")}})
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "22P02" {
			t.Errorf("Insert() = %v, want SQLSTATE 22P02", err)
		}
		assertNoStoreSentinel(t, err)
		assertCounts(t, countAll(ctx, t, db), rowCounts{})
	})
}

func TestInsert_ScaleAndBoundaries(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)

	t.Run("10,000 Tasks in parallel chains", func(t *testing.T) {
		key := newUUID()
		in := parallelChains(key, 10_000, 50)
		mustValidate(t, in)
		wf, err := store.Insert(ctx, db, in)
		if err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		if len(wf.Tasks) != 10_000 {
			t.Errorf("returned Tasks = %d, want 10000", len(wf.Tasks))
		}
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{1, 10_000, 9_800})
	})

	t.Run("dense shape: 90,000 edges", func(t *testing.T) {
		key := newUUID()
		in := denseLayers(key)
		mustValidate(t, in)
		if _, err := store.Insert(ctx, db, in); err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{1, 10_000, 90_000})
	})

	t.Run("255-code-point multibyte identifier", func(t *testing.T) {
		id := strings.Repeat("é", 254) + "😀"
		wf, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: newUUID(), Tasks: []workflow.NewTask{newTask(id)}})
		if err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		read, err := store.GetByID(ctx, db, wf.ID)
		if err != nil {
			t.Fatalf("GetByID() = %v", err)
		}
		if read.Tasks[0].Name != id {
			t.Errorf("Name = %q, want %q", read.Tasks[0].Name, id)
		}
	})

	t.Run("payload nested 10,000 levels", func(t *testing.T) {
		payload := strings.Repeat("[", 10_000) + strings.Repeat("]", 10_000)
		wf, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: newUUID(), Tasks: []workflow.NewTask{
			{TaskDefinition: workflow.TaskDefinition{ID: "deep"}, Payload: json.RawMessage(payload)},
		}})
		if err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		if strings.Count(string(wf.Tasks[0].Payload), "[") != 10_000 {
			t.Errorf("stored payload depth differs from 10000")
		}
	})

	t.Run("accepted numeric boundaries persist", func(t *testing.T) {
		for _, n := range []string{`1e131071`, `1e-16383`, `0e1073741823`, `9.9e131071`, `0.5e131072`} {
			if _, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: newUUID(), Tasks: []workflow.NewTask{
				{TaskDefinition: workflow.TaskDefinition{ID: "n"}, Payload: json.RawMessage(n)},
			}}); err != nil {
				t.Errorf("Insert(payload %s) = %v, want success", n, err)
			}
		}
	})

	t.Run("D-1 drift guard: PostgreSQL rejects the first value beyond each limit", func(t *testing.T) {
		for _, n := range []string{`1e131072`, `1e-16384`, `0e1073741824`} {
			var out string
			if err := db.QueryRowContext(ctx, `SELECT $1::text::jsonb::text`, n).Scan(&out); err == nil {
				t.Errorf("PostgreSQL accepted %s as jsonb (%s); the D-1 limits have drifted", n, out)
			}
		}
	})
}

// countingTracer counts every query, batch and COPY started on its connections.
type countingTracer struct {
	starts atomic.Int64
}

func (c *countingTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.starts.Add(1)
	return ctx
}

func (*countingTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (c *countingTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.starts.Add(1)
	return ctx
}

func (*countingTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (*countingTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func (c *countingTracer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	c.starts.Add(1)
	return ctx
}

func (*countingTracer) TraceCopyFromEnd(context.Context, *pgx.Conn, pgx.TraceCopyFromEndData) {}

func TestInsert_ConstantRoundTrips(t *testing.T) {
	_, cfg := newTestDB(t)
	ctx := testContext(t)
	tracer := &countingTracer{}
	tracedCfg := cfg.Copy()
	tracedCfg.Tracer = tracer
	traced := stdlib.OpenDB(*tracedCfg)
	t.Cleanup(func() { _ = traced.Close() })
	traced.SetMaxOpenConns(1)

	// Warm up the connection and its statement cache so every measured insert sees the same state.
	if _, err := store.Insert(ctx, traced, parallelChains(newUUID(), 50, 50)); err != nil {
		t.Fatalf("warm-up Insert() = %v", err)
	}

	sizes := []int{50, 1_000, 10_000}
	counts := make([]int64, len(sizes))
	for i, n := range sizes {
		tracer.starts.Store(0)
		if _, err := store.Insert(ctx, traced, parallelChains(newUUID(), n, 50)); err != nil {
			t.Fatalf("Insert(N=%d) = %v", n, err)
		}
		counts[i] = tracer.starts.Load()
		t.Logf("FR-012 round trips: N=%d count=%d", n, counts[i])
	}
	if counts[0] != counts[1] || counts[1] != counts[2] {
		t.Errorf("round trips per insertion = %v for N = %v, want all equal", counts, sizes)
	}
}

// --- US-2: duplicate detection and lookup by key ---

// snapshotRows returns every workflows, tasks and task_edges row as text, in a fixed order.
func snapshotRows(ctx context.Context, t *testing.T, db *sql.DB) string {
	t.Helper()
	var s string
	err := db.QueryRowContext(ctx, `
		SELECT coalesce((SELECT string_agg(w::text, '|' ORDER BY w.id) FROM workflows w), '') || '#' ||
		       coalesce((SELECT string_agg(t::text, '|' ORDER BY t.id) FROM tasks t), '') || '#' ||
		       coalesce((SELECT string_agg(e::text, '|' ORDER BY e.prereq_id, e.dependent_id) FROM task_edges e), '')`).Scan(&s)
	if err != nil {
		t.Fatalf("snapshot rows: %v", err)
	}
	return s
}

func TestInsert_DuplicateKey(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	key := newUUID()
	original, err := store.Insert(ctx, db, parallelChains(key, 4, 2))
	if err != nil {
		t.Fatalf("Insert() = %v", err)
	}
	before := snapshotRows(ctx, t, db)

	t.Run("pool", func(t *testing.T) {
		_, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: key, Tasks: []workflow.NewTask{newTask("other"), newTask("x", "other")}})
		if !errors.Is(err, workflow.ErrDuplicateIdempotencyKey) {
			t.Fatalf("Insert() = %v, want ErrDuplicateIdempotencyKey", err)
		}
		if after := snapshotRows(ctx, t, db); after != before {
			t.Errorf("rows changed after a duplicate insert:\nbefore %s\nafter  %s", before, after)
		}
	})

	t.Run("caller transaction stays usable", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		_, err = store.Insert(ctx, tx, workflow.NewWorkflow{IdempotencyKey: key, Tasks: []workflow.NewTask{newTask("other")}})
		if !errors.Is(err, workflow.ErrDuplicateIdempotencyKey) {
			t.Fatalf("Insert() = %v, want ErrDuplicateIdempotencyKey", err)
		}
		existing, err := store.GetByIdempotencyKey(ctx, tx, key)
		if err != nil {
			t.Fatalf("GetByIdempotencyKey(tx) = %v", err)
		}
		if !reflect.DeepEqual(existing, original) {
			t.Errorf("GetByIdempotencyKey(tx) = %+v, want %+v", existing, original)
		}
		if err := tx.Commit(); err != nil {
			t.Errorf("Commit = %v, want success", err)
		}
		if after := snapshotRows(ctx, t, db); after != before {
			t.Errorf("rows changed after a duplicate insert in a transaction")
		}
	})

	t.Run("lookup by key equals the inserted Workflow", func(t *testing.T) {
		got, err := store.GetByIdempotencyKey(ctx, db, key)
		if err != nil {
			t.Fatalf("GetByIdempotencyKey() = %v", err)
		}
		if !reflect.DeepEqual(got, original) {
			t.Errorf("GetByIdempotencyKey() = %+v, want %+v", got, original)
		}
	})

	t.Run("unknown key", func(t *testing.T) {
		if _, err := store.GetByIdempotencyKey(ctx, db, newUUID()); !errors.Is(err, workflow.ErrNotFound) {
			t.Errorf("GetByIdempotencyKey() = %v, want ErrNotFound", err)
		}
	})
}

// acquireConns reserves n connections up front so a race cannot run short mid-way.
func acquireConns(t *testing.T, db *sql.DB, n int) []*sql.Conn {
	t.Helper()
	db.SetMaxOpenConns(n + 5)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conns := make([]*sql.Conn, 0, n)
	for len(conns) < n {
		c, err := db.Conn(ctx)
		if err != nil {
			for _, held := range conns {
				_ = held.Close()
			}
			t.Fatalf("connection budget exhausted: got %d of %d: %v", len(conns), n, err)
		}
		conns = append(conns, c)
	}
	t.Cleanup(func() {
		for _, c := range conns {
			_ = c.Close()
		}
	})
	return conns
}

func TestInsert_ConcurrentDuplicates(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	const racers = 50
	conns := acquireConns(t, db, racers)
	key := newUUID()

	errs := make([]error, racers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range racers {
		wg.Go(func() {
			in := workflow.NewWorkflow{IdempotencyKey: key, Tasks: []workflow.NewTask{
				newTask(fmt.Sprintf("r%d-a", i)), newTask(fmt.Sprintf("r%d-b", i), fmt.Sprintf("r%d-a", i)),
			}}
			<-start
			_, errs[i] = store.Insert(ctx, conns[i], in)
		})
	}
	close(start)
	wg.Wait()

	winner, duplicates := -1, 0
	for i, err := range errs {
		switch {
		case err == nil:
			if winner >= 0 {
				t.Errorf("racers %d and %d both succeeded", winner, i)
			}
			winner = i
		case errors.Is(err, workflow.ErrDuplicateIdempotencyKey):
			duplicates++
		default:
			t.Errorf("racer %d: Insert() = %v, want success or ErrDuplicateIdempotencyKey", i, err)
		}
	}
	if winner < 0 || duplicates != racers-1 {
		t.Fatalf("successes = %v, duplicates = %d, want 1 and %d", winner >= 0, duplicates, racers-1)
	}
	assertCounts(t, countAll(ctx, t, db), rowCounts{1, 2, 1})
	var names string
	if err := db.QueryRowContext(ctx, `SELECT string_agg(name, ',' ORDER BY name) FROM tasks`).Scan(&names); err != nil {
		t.Fatalf("read names: %v", err)
	}
	if want := fmt.Sprintf("r%d-a,r%d-b", winner, winner); names != want {
		t.Errorf("stored Tasks = %s, want only the winner's %s", names, want)
	}
}

// --- US-3: reads ---

// assertPopulatedTask checks every column of Task A as TestGetByID_ReturnsEveryColumn set it.
func assertPopulatedTask(t *testing.T, a task.Task, workflowID, lease string, expires, next time.Time) {
	t.Helper()
	timeIs := func(p *time.Time, want time.Time) bool { return p != nil && p.Equal(want) }
	stringIs := func(p *string, want string) bool { return p != nil && *p == want }
	checks := []struct {
		field string
		ok    bool
	}{
		{"ID", a.ID != ""},
		{"WorkflowID", a.WorkflowID == workflowID},
		{"Name", a.Name == "A"},
		{"Payload", jsonEqual(t, a.Payload, []byte(`{"a":1}`))},
		{"ResultPayload", a.ResultPayload != nil && jsonEqual(t, a.ResultPayload, []byte(`{"out":[1,2]}`))},
		{"State", a.State == task.StateClaimed},
		{"WorkerID", stringIs(a.WorkerID, "worker-7")},
		{"LeaseToken", stringIs(a.LeaseToken, lease)},
		{"ExpiresAt", timeIs(a.ExpiresAt, expires)},
		{"NextEligibleAt", timeIs(a.NextEligibleAt, next)},
		{"AttemptCount", a.AttemptCount == 2},
		{"CreatedAt", !a.CreatedAt.IsZero()},
		{"UpdatedAt", !a.UpdatedAt.IsZero()},
	}
	for _, c := range checks {
		if !c.ok {
			t.Errorf("Task A %s is not as set; Task = %+v", c.field, a)
		}
	}
}

// assertAbsentNullables checks that an untouched Task has absent nullable fields and a {} payload.
func assertAbsentNullables(t *testing.T, c task.Task) {
	t.Helper()
	if c.ResultPayload != nil || c.WorkerID != nil || c.LeaseToken != nil || c.ExpiresAt != nil || c.NextEligibleAt != nil {
		t.Errorf("Task %q = %+v, want nil nullable fields", c.Name, c)
	}
	if !jsonEqual(t, c.Payload, []byte(`{}`)) {
		t.Errorf("Task %q payload = %s, want {}", c.Name, c.Payload)
	}
}

func TestGetByID_ReturnsEveryColumn(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	key := newUUID()
	in := workflow.NewWorkflow{IdempotencyKey: key, Tasks: []workflow.NewTask{
		{TaskDefinition: workflow.TaskDefinition{ID: "A"}, Payload: json.RawMessage(`{"a":1}`)},
		{TaskDefinition: workflow.TaskDefinition{ID: "B", Prerequisites: []string{"A"}}, Payload: json.RawMessage(`{"b":2}`)},
		{TaskDefinition: workflow.TaskDefinition{ID: "C"}},
	}}
	inserted, err := store.Insert(ctx, db, in)
	if err != nil {
		t.Fatalf("Insert() = %v", err)
	}

	expires := time.Now().Add(time.Minute).Truncate(time.Microsecond)
	next := expires.Add(time.Hour)
	lease := newUUID()
	if _, err = db.ExecContext(ctx, `
		UPDATE tasks SET worker_id = 'worker-7', lease_token = $1, expires_at = $2, next_eligible_at = $3,
		       attempt_count = 2, state = 'Claimed', result_payload = '{"out": [1, 2]}'
		WHERE name = 'A'`, lease, expires, next); err != nil {
		t.Fatalf("update A: %v", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE tasks SET result_payload = 'null' WHERE name = 'B'`); err != nil {
		t.Fatalf("update B: %v", err)
	}

	wf, err := store.GetByID(ctx, db, inserted.ID)
	if err != nil {
		t.Fatalf("GetByID() = %v", err)
	}
	if wf.ID != inserted.ID || wf.IdempotencyKey != key || wf.Status != workflow.StatusPending ||
		!wf.CreatedAt.Equal(inserted.CreatedAt) || !wf.UpdatedAt.Equal(inserted.UpdatedAt) {
		t.Errorf("Workflow columns = %+v, want those of %+v", wf, inserted)
	}
	if len(wf.Tasks) != 3 {
		t.Fatalf("Tasks = %d, want 3", len(wf.Tasks))
	}
	assertPopulatedTask(t, wf.Tasks[0], wf.ID, lease, expires, next)
	if b := wf.Tasks[1]; b.ResultPayload == nil || string(b.ResultPayload) != "null" {
		t.Errorf("Task B ResultPayload = %#v, want non-nil \"null\"", b.ResultPayload)
	}
	assertAbsentNullables(t, wf.Tasks[2])

	byKey, err := store.GetByIdempotencyKey(ctx, db, key)
	if err != nil {
		t.Fatalf("GetByIdempotencyKey() = %v", err)
	}
	if !reflect.DeepEqual(byKey, wf) {
		t.Errorf("GetByIdempotencyKey() = %+v, want GetByID() result %+v", byKey, wf)
	}
	for _, read := range []workflow.Workflow{wf, byKey} {
		for i, tk := range read.Tasks {
			if tk.Name != in.Tasks[i].ID {
				t.Errorf("Task %d name = %q, want %q", i, tk.Name, in.Tasks[i].ID)
			}
		}
	}
}

func TestGetByID_NotFoundAndMalformed(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)

	if _, err := store.GetByID(ctx, db, newUUID()); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("GetByID(unknown) = %v, want ErrNotFound", err)
	}
	_, err := store.GetByID(ctx, db, "not-a-uuid")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "22P02" {
		t.Errorf("GetByID(malformed) = %v, want SQLSTATE 22P02", err)
	}
	assertNoStoreSentinel(t, err)
}

func TestGetByID_TaskOrder(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	names := []string{"b", "B", "a", "A", "é", "e", "E", "z", "Ω", "日本", "Zebra", "ä", "_x", "10", "9"}
	shuffled := append([]string(nil), names...)
	for i := len(shuffled) - 1; i > 0; i-- {
		n, _ := rand.Int(rand.Reader, big.NewInt(int64(i+1)))
		j := int(n.Int64())
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	}
	in := workflow.NewWorkflow{IdempotencyKey: newUUID()}
	for _, n := range shuffled {
		in.Tasks = append(in.Tasks, newTask(n))
	}
	inserted, err := store.Insert(ctx, db, in)
	if err != nil {
		t.Fatalf("Insert() = %v", err)
	}
	want := append([]string(nil), names...)
	sort.Strings(want)

	for range 5 {
		wf, err := store.GetByID(ctx, db, inserted.ID)
		if err != nil {
			t.Fatalf("GetByID() = %v", err)
		}
		got := make([]string, len(wf.Tasks))
		for i, tk := range wf.Tasks {
			got[i] = tk.Name
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Task order = %q, want %q", got, want)
		}
	}
	got := make([]string, len(inserted.Tasks))
	for i, tk := range inserted.Tasks {
		got[i] = tk.Name
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Insert() Task order = %q, want %q", got, want)
	}
}

func TestGetByID_UncommittedInsertVisibleOnlyInsideTransaction(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	wf, err := store.Insert(ctx, tx, parallelChains(newUUID(), 3, 3))
	if err != nil {
		t.Fatalf("Insert() = %v", err)
	}
	inside, err := store.GetByID(ctx, tx, wf.ID)
	if err != nil {
		t.Fatalf("GetByID(tx) = %v", err)
	}
	if !reflect.DeepEqual(inside, wf) {
		t.Errorf("GetByID(tx) = %+v, want %+v", inside, wf)
	}
	if _, err := store.GetByID(ctx, db, wf.ID); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("GetByID(pool) = %v, want ErrNotFound", err)
	}
}

// mvccValues are the three values the writer changes.
type mvccValues struct {
	stateA   string
	resultB  string // JSON text, or "" when absent
	wfStatus workflow.Status
}

func readMVCCValues(ctx context.Context, t *testing.T, h workflow.DatastoreHandle, id string) mvccValues {
	t.Helper()
	wf, err := store.GetByID(ctx, h, id)
	if err != nil {
		t.Fatalf("GetByID() = %v", err)
	}
	return mvccValues{stateA: string(wf.Tasks[0].State), resultB: string(wf.Tasks[1].ResultPayload), wfStatus: wf.Status}
}

func TestGetByID_SnapshotVisibility(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	wf, err := store.Insert(ctx, db, workflow.NewWorkflow{IdempotencyKey: newUUID(), Tasks: []workflow.NewTask{newTask("A"), newTask("B")}})
	if err != nil {
		t.Fatalf("Insert() = %v", err)
	}

	write := func(t *testing.T, v mvccValues) *sql.Tx {
		t.Helper()
		w, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("begin writer: %v", err)
		}
		for _, stmt := range []struct {
			sql string
			arg string
		}{
			{`UPDATE tasks SET state = $1 WHERE name = 'A'`, v.stateA},
			{`UPDATE tasks SET result_payload = $1::text::jsonb WHERE name = 'B'`, v.resultB},
			{`UPDATE workflows SET status = $1`, string(v.wfStatus)},
		} {
			if _, err := w.ExecContext(ctx, stmt.sql, stmt.arg); err != nil {
				t.Fatalf("writer %q: %v", stmt.sql, err)
			}
		}
		return w
	}

	initial := mvccValues{stateA: "Pending", resultB: "", wfStatus: workflow.StatusPending}

	t.Run("pool reads", func(t *testing.T) {
		changed := mvccValues{stateA: "Eligible", resultB: `{"r": 1}`, wfStatus: workflow.StatusFailed}
		w := write(t, changed)
		if got := readMVCCValues(ctx, t, db, wf.ID); got != initial {
			t.Errorf("before commit = %+v, want all old values %+v", got, initial)
		}
		if err := w.Commit(); err != nil {
			t.Fatalf("commit writer: %v", err)
		}
		if got := readMVCCValues(ctx, t, db, wf.ID); got != changed {
			t.Errorf("after commit = %+v, want all new values %+v", got, changed)
		}
		initial = changed
	})

	t.Run("reads inside a caller transaction opened before the commit", func(t *testing.T) {
		reader, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("begin reader: %v", err)
		}
		defer func() { _ = reader.Rollback() }()
		changed := mvccValues{stateA: "Failed", resultB: `{"r": 2}`, wfStatus: workflow.StatusSucceeded}
		w := write(t, changed)
		if got := readMVCCValues(ctx, t, reader, wf.ID); got != initial {
			t.Errorf("before commit = %+v, want all old values %+v", got, initial)
		}
		if err := w.Commit(); err != nil {
			t.Fatalf("commit writer: %v", err)
		}
		if got := readMVCCValues(ctx, t, reader, wf.ID); got != changed {
			t.Errorf("after commit, same reader tx = %+v, want all new values %+v", got, changed)
		}
	})
}
