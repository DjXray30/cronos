//go:build integration

package task_test

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"cronos/internal/task"
	"cronos/internal/workflow"
)

// insertGraph stores a Workflow with roots r1 and r2, dependents d1 (after r1) and d2 (after r1 and r2),
// and roots s1 and f1, which are then moved to Succeeded and Failed with direct SQL.
// It returns the Workflow id and the Task ids by name.
func insertGraph(ctx context.Context, t *testing.T, db *sql.DB) (workflowID string, ids map[string]string) {
	t.Helper()
	in := workflow.NewWorkflow{IdempotencyKey: newUUID(), Tasks: []workflow.NewTask{
		{TaskDefinition: workflow.TaskDefinition{ID: "r1"}},
		{TaskDefinition: workflow.TaskDefinition{ID: "r2"}},
		{TaskDefinition: workflow.TaskDefinition{ID: "d1", Prerequisites: []string{"r1"}}},
		{TaskDefinition: workflow.TaskDefinition{ID: "d2", Prerequisites: []string{"r1", "r2"}}},
		{TaskDefinition: workflow.TaskDefinition{ID: "s1"}},
		{TaskDefinition: workflow.TaskDefinition{ID: "f1"}},
	}}
	wf, err := workflow.Store{}.Insert(ctx, db, in)
	if err != nil {
		t.Fatalf("Insert() = %v", err)
	}
	ids = make(map[string]string, len(wf.Tasks))
	for i := range wf.Tasks {
		ids[wf.Tasks[i].Name] = wf.Tasks[i].ID
	}
	if _, err := db.ExecContext(ctx, `UPDATE tasks SET state = 'Succeeded' WHERE id = $1`, ids["s1"]); err != nil {
		t.Fatalf("set s1 Succeeded: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE tasks SET state = 'Failed' WHERE id = $1`, ids["f1"]); err != nil {
		t.Fatalf("set f1 Failed: %v", err)
	}
	return wf.ID, ids
}

// statesByName reads the state of every Task of a Workflow.
func statesByName(ctx context.Context, t *testing.T, db *sql.DB, workflowID string) map[string]string {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT name, state FROM tasks WHERE workflow_id = $1`, workflowID)
	if err != nil {
		t.Fatalf("read states: %v", err)
	}
	defer rows.Close()
	states := map[string]string{}
	for rows.Next() {
		var name, state string
		if err := rows.Scan(&name, &state); err != nil {
			t.Fatalf("scan state: %v", err)
		}
		states[name] = state
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return states
}

// idSet returns the values of ids as a set.
func idSet(ids map[string]string) map[string]bool {
	set := make(map[string]bool, len(ids))
	for _, id := range ids {
		set[id] = true
	}
	return set
}

func TestPromoteTasksWithoutPrerequisites_Committed(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	listener := listen(ctx, t, cfg)
	workflowID, ids := insertGraph(ctx, t, db)

	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	got, err := store.PromoteTasksWithoutPrerequisites(ctx, tx, workflowID)
	if err != nil {
		t.Fatalf("PromoteTasksWithoutPrerequisites() = %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	slices.Sort(got)
	want := []string{ids["r1"], ids["r2"]}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("promoted ids = %v, want r1 and r2 %v", got, want)
	}
	wantStates := map[string]string{
		"r1": "Eligible", "r2": "Eligible", "d1": "Pending", "d2": "Pending", "s1": "Succeeded", "f1": "Failed",
	}
	if states := statesByName(ctx, t, db, workflowID); !mapsEqual(states, wantStates) {
		t.Errorf("states = %v, want %v", states, wantStates)
	}

	sentinel := newUUID()
	sendSentinel(ctx, t, db, sentinel)
	if n := drainUntilSentinel(ctx, t, listener, sentinel, idSet(ids)); n != len(want) {
		t.Errorf("notifications for this Workflow's Tasks = %d, want %d (one per promoted id)", n, len(want))
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func TestPromoteTasksWithoutPrerequisites_RolledBack(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	listener := listen(ctx, t, cfg)
	workflowID, ids := insertGraph(ctx, t, db)
	before := statesByName(ctx, t, db, workflowID)

	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	got, err := store.PromoteTasksWithoutPrerequisites(ctx, tx, workflowID)
	if err != nil {
		t.Fatalf("PromoteTasksWithoutPrerequisites() = %v", err)
	}
	if len(got) != 2 {
		t.Errorf("promoted ids inside the transaction = %d, want 2", len(got))
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	if after := statesByName(ctx, t, db, workflowID); !mapsEqual(after, before) {
		t.Errorf("states after rollback = %v, want unchanged %v", after, before)
	}
	sentinel := newUUID()
	sendSentinel(ctx, t, db, sentinel)
	if n := drainUntilSentinel(ctx, t, listener, sentinel, idSet(ids)); n != 0 {
		t.Errorf("notifications after rollback = %d, want 0", n)
	}
}

func TestPromoteTasksWithoutPrerequisites_UnknownWorkflow(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)

	got, err := store.PromoteTasksWithoutPrerequisites(ctx, db, newUUID())
	if err != nil {
		t.Fatalf("PromoteTasksWithoutPrerequisites() = %v", err)
	}
	if got == nil || len(got) != 0 {
		t.Errorf("ids = %#v, want an empty non-nil slice", got)
	}
}

// TestPromoteTasksWithoutPrerequisites_PlanUsesPartialIndex guards research R-01 / RK-7 (F-012):
// after more executions than PostgreSQL needs to consider a generic plan, the prepared statement
// still gets custom plans, which can use idx_tasks_compaction_check.
func TestPromoteTasksWithoutPrerequisites_PlanUsesPartialIndex(t *testing.T) {
	const otherWorkflows, tasksPerWorkflow, executions = 20, 500, 7
	db, cfg := newTestDB(t)
	ctx := testContext(t)

	if _, err := db.ExecContext(ctx, `
		WITH w AS (
		    INSERT INTO workflows (idempotency_key)
		    SELECT uuid_generate_v4() FROM generate_series(1, $1)
		    RETURNING id
		)
		INSERT INTO tasks (workflow_id, name, state)
		SELECT w.id, 't' || g, CASE WHEN g % 2 = 0 THEN 'Pending' ELSE 'Succeeded' END
		FROM w CROSS JOIN generate_series(1, $2) AS g`, otherWorkflows, tasksPerWorkflow); err != nil {
		t.Fatalf("seed other Workflows: %v", err)
	}
	workflowID, _ := insertGraph(ctx, t, db)
	if _, err := db.ExecContext(ctx, `ANALYZE workflows, tasks, task_edges`); err != nil {
		t.Fatalf("ANALYZE: %v", err)
	}

	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	if _, err := conn.Exec(ctx, `PREPARE promote AS `+promoteSQL(t)); err != nil {
		t.Fatalf("PREPARE: %v", err)
	}
	execute := fmt.Sprintf(`EXECUTE promote('%s', '%s', '%s')`, workflowID, task.StatePending, task.StateEligible)
	for i := range executions {
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("begin %d: %v", i, err)
		}
		if _, err := tx.Exec(ctx, execute); err != nil {
			t.Fatalf("EXECUTE %d: %v", i, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatalf("rollback %d: %v", i, err)
		}
	}

	var plan string
	if err := conn.QueryRow(ctx, `EXPLAIN (FORMAT JSON) `+execute).Scan(&plan); err != nil {
		t.Fatalf("EXPLAIN: %v", err)
	}
	if !strings.Contains(plan, "idx_tasks_compaction_check") {
		t.Errorf("plan does not use idx_tasks_compaction_check:\n%s", plan)
	}
	var genericPlans, customPlans int64
	if err := conn.QueryRow(ctx,
		`SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name = 'promote'`,
	).Scan(&genericPlans, &customPlans); err != nil {
		t.Fatalf("read pg_prepared_statements: %v", err)
	}
	if genericPlans != 0 {
		t.Errorf("generic_plans = %d (custom_plans = %d), want 0", genericPlans, customPlans)
	}
}

// promoteSQL captures the statement that PromoteTasksWithoutPrerequisites sends, through a
// recording handle, so the guard tests the production text rather than a copy.
func promoteSQL(t *testing.T) string {
	t.Helper()
	h := &capturingHandle{}
	_, _ = store.PromoteTasksWithoutPrerequisites(context.Background(), h, newUUID())
	if h.query == "" {
		t.Fatal("PromoteTasksWithoutPrerequisites sent no query")
	}
	return h.query
}

// capturingHandle records the query it receives and fails it.
type capturingHandle struct {
	query string
}

func (h *capturingHandle) QueryContext(_ context.Context, query string, _ ...any) (*sql.Rows, error) {
	h.query = query
	return nil, sql.ErrConnDone
}
