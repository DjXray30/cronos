//go:build integration

package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"cronos/internal/task"
	"cronos/internal/workflow"
)

// ---------------------------------------------------------------------------
// Failure cascade integration harness (022 research R-09): per-test migrated databases, the failing
// Task seeded Eligible at attempt_count 2 and claimed (attempt 3), then committed by commitTerminal,
// with task_eligible observed on a dedicated LISTEN connection.
//
// Every TC-I-010 case follows one pattern: seed → listenEligible → failTerminally, which ages the
// Workflow, snapshots every Task and the Workflow, runs a rolled-back probe of the terminal
// transaction to read the cascade count and proves the probe left every snapshot unchanged, then
// brackets the production commitTerminal with datastoreNow and requires the Workflow Failed inside
// that bracket → per-Task assertions → requireNotifications with none expected (Story 1 scenario 10,
// plan D-5).
//
// TC-144: TC-I-010 (Story 1, Story 2 scenarios 1, 2 and 4). TC-145: sibling success, atomicity and
// Workflow isolation (Story 2 scenario 3, Story 3 scenario 4, Story 4). TC-147: a running Worker
// fails a chain end to end (Story 5).
// ---------------------------------------------------------------------------

// terminalClaimAttempt is the attempt count a claim of an eligibleSeedAt(2) Task makes, which is
// the test's MAX_TASK_ATTEMPTS, so commitTerminal at it is the real terminal commit (R-09).
const terminalClaimAttempt = 3

// claimFailing seeds the Task that will fail terminally, Eligible at attempt_count 2 and an hour
// old, and claims it, so the claim makes its last attempt. Seed every other Eligible Task after it.
func claimFailing(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string) lease {
	t.Helper()
	return claimForCommit(ctx, t, sqlDB, wf, eligibleSeedAt(terminalClaimAttempt-1))
}

// seedClaimedByOther seeds a Claimed Task holding a live Lease of another Worker.
func seedClaimedByOther(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string) string {
	t.Helper()
	id := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Claimed", attemptCount: 1})
	setLease(ctx, t, sqlDB, id,
		"worker_id = 'other-worker', lease_token = uuid_generate_v4(), expires_at = NOW() + INTERVAL '30 seconds'")
	return id
}

// requireOnlyStateBecameFailed fails unless id is Failed and every other column equals before.
func requireOnlyStateBecameFailed(ctx context.Context, t *testing.T, sqlDB *sql.DB, before taskRow) {
	t.Helper()
	want := before
	want.state = string(task.StateFailed)
	if got := readTask(ctx, t, sqlDB, before.id); got != want {
		t.Errorf("Task %s:\n got %+v\nwant %+v (only state changed to Failed)", before.id, got, want)
	}
}

// requireWorkflowFailedAt fails unless wf is Failed with t0 <= updated_at <= t1 and updated_at later
// than before's, compared as timestamptz in SQL, and every other column equals before's.
func requireWorkflowFailedAt(ctx context.Context, t *testing.T, sqlDB *sql.DB, before workflowRow, t0, t1 string) {
	t.Helper()
	var inWindow bool
	if err := sqlDB.QueryRowContext(ctx, `
		SELECT $2::timestamptz <= updated_at AND updated_at <= $3::timestamptz AND updated_at > $4::timestamptz
		FROM workflows WHERE id = $1`, before.id, t0, t1, before.updatedAt).Scan(&inWindow); err != nil {
		t.Fatalf("read workflow updated_at: %v", err)
	}
	got := readWorkflowRow(ctx, t, sqlDB, before.id)
	if got.status != "Failed" || !inWindow {
		t.Fatalf("Workflow %+v, want Failed with updated_at in [%s, %s] and after %s", got, t0, t1, before.updatedAt)
	}
	want := before
	want.status, want.updatedAt = got.status, got.updatedAt
	if got != want {
		t.Errorf("Workflow columns besides status and updated_at changed:\nbefore %+v\nafter  %+v", before, got)
	}
}

// readTupleXmin returns the xmin of id's current row version. Any UPDATE that writes the row, even
// with unchanged values, gives it a new xmin; an UPDATE whose WHERE excludes it does not
// ([ASSUMPTION] XMIN_DETECTS_REWRITE).
func readTupleXmin(ctx context.Context, t *testing.T, sqlDB *sql.DB, id string) string {
	t.Helper()
	var xmin string
	if err := sqlDB.QueryRowContext(ctx, "SELECT xmin::text FROM tasks WHERE id = $1", id).Scan(&xmin); err != nil {
		t.Fatalf("read xmin of %s: %v", id, err)
	}
	return xmin
}

// probeFailureCascade runs the production terminal transaction's statements for l on sqlDB, in
// production order, records evaluateOnFailure's count and rolls back, so nothing is left behind.
// commitTerminal discards the count, so this is where an integration test reads it (plan D-7).
func probeFailureCascade(ctx context.Context, t *testing.T, sqlDB *sql.DB, l lease) int64 {
	t.Helper()
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("probe begin: %v", err)
	}
	defer func() {
		if rbErr := tx.Rollback(); rbErr != nil {
			t.Fatalf("probe rollback: %v", rbErr)
		}
	}()
	res, err := tx.ExecContext(ctx, terminalCommitStatement, l.taskID, l.token, l.workerIdentity)
	if err != nil {
		t.Fatalf("probe terminal update: %v", err)
	}
	if n, rowsErr := res.RowsAffected(); rowsErr != nil || n != 1 {
		t.Fatalf("probe terminal update matched %d rows (%v), want 1", n, rowsErr)
	}
	cascaded, err := evaluateOnFailure(ctx, tx, l.taskID)
	if err != nil {
		t.Fatalf("probe evaluateOnFailure: %v", err)
	}
	return cascaded
}

// terminalRun is what failTerminally observed: the pre-commit snapshots and the probe's count.
type terminalRun struct {
	before   map[string]taskRow
	wfBefore workflowRow
	cascaded int64
}

// failTerminally commits l's terminal failure in wf following the TC-I-010 pattern: it ages wf,
// snapshots l's Task, ids and wf, probes the cascade count and requires the probe to have changed
// nothing, then brackets commitTerminal with datastoreNow, requires committed, the failing Task
// Failed with its Lease cleared, and wf Failed with updated_at inside the bracket.
func failTerminally(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string, l lease, ids ...string) terminalRun {
	t.Helper()
	ageWorkflow(ctx, t, sqlDB, wf)
	run := terminalRun{
		before:   readTaskRows(ctx, t, sqlDB, append([]string{l.taskID}, ids...)...),
		wfBefore: readWorkflowRow(ctx, t, sqlDB, wf),
	}
	run.cascaded = probeFailureCascade(ctx, t, sqlDB, l)
	requireTasksUnchanged(ctx, t, sqlDB, run.before)
	requireWorkflowUnchanged(ctx, t, sqlDB, run.wfBefore)

	t0 := datastoreNow(ctx, t, sqlDB)
	outcome, err := commitTerminal(ctx, sqlDB, l, terminalClaimAttempt)
	requireCommit(t, outcome, err, commitCommitted)
	t1 := datastoreNow(ctx, t, sqlDB)

	want := run.before[l.taskID]
	want.state, want.leaseToken = string(task.StateFailed), sql.NullString{}
	if got := readTask(ctx, t, sqlDB, l.taskID); got != want {
		t.Fatalf("failing Task:\n got %+v\nwant %+v (Failed with the Lease cleared)", got, want)
	}
	requireWorkflowFailedAt(ctx, t, sqlDB, run.wfBefore, t0, t1)
	return run
}

func requireCascaded(t *testing.T, run terminalRun, want int64) {
	t.Helper()
	if run.cascaded != want {
		t.Fatalf("probe cascade count = %d, want %d", run.cascaded, want)
	}
}

// requireSnapshots fails unless every one of ids still equals its snapshot in run.
func requireSnapshots(ctx context.Context, t *testing.T, sqlDB *sql.DB, run terminalRun, ids ...string) {
	t.Helper()
	want := make(map[string]taskRow, len(ids))
	for _, id := range ids {
		want[id] = run.before[id]
	}
	requireTasksUnchanged(ctx, t, sqlDB, want)
}

// ---------------------------------------------------------------------------
// TC-144: TC-I-010 → TC-13 and TC-26 (Failed half)
// ---------------------------------------------------------------------------

func TestFailureCascadeIntegration_TCI010_SingleDependent(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	listen := listenEligible(ctx, t, urls)

	run := failTerminally(ctx, t, sqlDB, wf, a, b)
	requireCascaded(t, run, 1)
	requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[b])
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_Chain(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	c := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	d := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	seedEdge(ctx, t, sqlDB, b, c)
	seedEdge(ctx, t, sqlDB, c, d)
	listen := listenEligible(ctx, t, urls)

	run := failTerminally(ctx, t, sqlDB, wf, a, b, c, d)
	requireCascaded(t, run, 3)
	for _, id := range []string{b, c, d} {
		requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[id])
	}
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_Diamond(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	c := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	d := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	seedEdge(ctx, t, sqlDB, a.taskID, c)
	seedEdge(ctx, t, sqlDB, b, d)
	seedEdge(ctx, t, sqlDB, c, d)
	listen := listenEligible(ctx, t, urls)

	run := failTerminally(ctx, t, sqlDB, wf, a, b, c, d)
	// 3, not 4: D, reached by two paths, is written once.
	requireCascaded(t, run, 3)
	for _, id := range []string{b, c, d} {
		requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[id])
	}
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_SharedPrereqUntouched(t *testing.T) {
	for _, state := range []string{"Succeeded", "Eligible", "Claimed", "Pending"} {
		t.Run("X "+state, func(t *testing.T) {
			urls, sqlDB := newClaimTestDatabase(t)
			ctx := t.Context()
			wf := seedWorkflow(ctx, t, sqlDB)
			a := claimFailing(ctx, t, sqlDB, wf)
			var x string
			if state == "Claimed" {
				x = seedClaimedByOther(ctx, t, sqlDB, wf)
			} else {
				x = seedTask(ctx, t, sqlDB, wf, taskSeed{state: state})
			}
			d := seedTask(ctx, t, sqlDB, wf, pendingSeed())
			seedEdge(ctx, t, sqlDB, a.taskID, d)
			seedEdge(ctx, t, sqlDB, x, d)
			listen := listenEligible(ctx, t, urls)

			run := failTerminally(ctx, t, sqlDB, wf, a, x, d)
			requireCascaded(t, run, 1)
			requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[d])
			requireSnapshots(ctx, t, sqlDB, run, x)
			requireNotifications(ctx, t, listen, sqlDB)
		})
	}
}

func TestFailureCascadeIntegration_TCI010_NonDependentsUnchanged(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	// A's own prerequisite, which succeeded before A became Eligible.
	p := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Succeeded"})
	seedEdge(ctx, t, sqlDB, p, a.taskID)
	// A sibling branch below the same prerequisite, one Task in every state, chained.
	siblings := []string{
		seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Succeeded"}),
		seedClaimedByOther(ctx, t, sqlDB, wf),
		seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible"}),
		seedTask(ctx, t, sqlDB, wf, pendingSeed()),
		seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Failed"}),
	}
	seedEdge(ctx, t, sqlDB, p, siblings[0])
	for i := 1; i < len(siblings); i++ {
		seedEdge(ctx, t, sqlDB, siblings[i-1], siblings[i])
	}
	// Another Workflow, with an edge of its own.
	other := seedWorkflow(ctx, t, sqlDB)
	op := seedTask(ctx, t, sqlDB, other, taskSeed{state: "Eligible"})
	od := seedTask(ctx, t, sqlDB, other, pendingSeed())
	seedEdge(ctx, t, sqlDB, op, od)
	otherBefore := readWorkflowRow(ctx, t, sqlDB, other)
	listen := listenEligible(ctx, t, urls)

	untouched := append([]string{p, op, od}, siblings...)
	run := failTerminally(ctx, t, sqlDB, wf, a, untouched...)
	requireCascaded(t, run, 0)
	requireSnapshots(ctx, t, sqlDB, run, untouched...)
	requireWorkflowUnchanged(ctx, t, sqlDB, otherBefore)
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_AlreadyFailedNotRewritten(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	f := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Failed"})
	p := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, f)
	seedEdge(ctx, t, sqlDB, a.taskID, p)
	xminF, xminP := readTupleXmin(ctx, t, sqlDB, f), readTupleXmin(ctx, t, sqlDB, p)
	listen := listenEligible(ctx, t, urls)

	run := failTerminally(ctx, t, sqlDB, wf, a, f, p)
	requireCascaded(t, run, 1)
	requireSnapshots(ctx, t, sqlDB, run, f)
	if got := readTupleXmin(ctx, t, sqlDB, f); got != xminF {
		t.Errorf("already-Failed dependent xmin %s → %s: it was rewritten", xminF, got)
	}
	requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[p])
	// Positive control: the observable sees a write in this very test.
	if got := readTupleXmin(ctx, t, sqlDB, p); got == xminP {
		t.Errorf("cascaded dependent xmin unchanged at %s: the xmin check cannot see a write", got)
	}
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_NoDependents(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	others := []string{
		seedTask(ctx, t, sqlDB, wf, pendingSeed()),
		seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible"}),
	}
	listen := listenEligible(ctx, t, urls)

	run := failTerminally(ctx, t, sqlDB, wf, a, others...)
	requireCascaded(t, run, 0)
	requireSnapshots(ctx, t, sqlDB, run, others...)
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_EligibleDependentFailed(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	e := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible"})
	seedEdge(ctx, t, sqlDB, a.taskID, e)
	listen := listenEligible(ctx, t, urls)

	run := failTerminally(ctx, t, sqlDB, wf, a, e)
	requireCascaded(t, run, 1)
	requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[e])
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_ClaimedAndSucceededSkippedButTraversed(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	k := seedClaimedByOther(ctx, t, sqlDB, wf)
	kp := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	s := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Succeeded"})
	sp := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, k)
	seedEdge(ctx, t, sqlDB, k, kp)
	seedEdge(ctx, t, sqlDB, a.taskID, s)
	seedEdge(ctx, t, sqlDB, s, sp)
	xmin := map[string]string{k: readTupleXmin(ctx, t, sqlDB, k), s: readTupleXmin(ctx, t, sqlDB, s)}
	listen := listenEligible(ctx, t, urls)

	run := failTerminally(ctx, t, sqlDB, wf, a, k, kp, s, sp)
	requireCascaded(t, run, 2)
	requireSnapshots(ctx, t, sqlDB, run, k, s)
	for id, before := range xmin {
		if got := readTupleXmin(ctx, t, sqlDB, id); got != before {
			t.Errorf("%s dependent %s xmin %s → %s: it was rewritten", run.before[id].state, id, before, got)
		}
	}
	requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[kp])
	requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[sp])
	requireNotifications(ctx, t, listen, sqlDB)
}

// Large cascade shape (spec Edge Cases, FR-01's maximum): 10,000 Tasks in 50 levels. A is level 0
// and the only root; every other Task n (1..9,999) is in level (n-1)/largeLevelWidth + 1 and
// depends on Task n-largeLevelWidth, or on A for level 1. 9,999 Tasks / 205 a level fills levels 1
// to 49, so the deepest chain is 50 Tasks long.
const (
	largeCascadeTasks = 10_000
	largeLevelWidth   = 205
	// productionLeaseTTLSeconds is LEASE_TTL_SECONDS's default, the production commit bound.
	productionLeaseTTLSeconds = 30
)

func TestFailureCascadeIntegration_TCI010_LargeCascade(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	if _, err := sqlDB.ExecContext(ctx, `
		INSERT INTO tasks (workflow_id, name, state)
		SELECT $1, 'n-' || g, 'Pending' FROM generate_series(1, $2::int) g`, wf, largeCascadeTasks-1); err != nil {
		t.Fatalf("seed tasks: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		WITH numbered AS (
		    SELECT id, substr(name, 3)::int AS n FROM tasks WHERE workflow_id = $1 AND name LIKE 'n-%'
		)
		INSERT INTO task_edges (prereq_id, dependent_id)
		SELECT COALESCE(p.id, $2::uuid), c.id
		FROM numbered c LEFT JOIN numbered p ON p.n = c.n - $3::int`, wf, a.taskID, largeLevelWidth); err != nil {
		t.Fatalf("seed edges: %v", err)
	}
	var levels int
	if err := sqlDB.QueryRowContext(ctx, `
		WITH RECURSIVE depth AS (
		    SELECT $1::uuid AS id, 1 AS level
		    UNION ALL
		    SELECT e.dependent_id, d.level + 1 FROM task_edges e JOIN depth d ON e.prereq_id = d.id
		)
		SELECT max(level) FROM depth`, a.taskID).Scan(&levels); err != nil {
		t.Fatalf("read depth: %v", err)
	}
	if levels != 50 {
		t.Fatalf("seeded Workflow has %d levels, want 50", levels)
	}
	listen := listenEligible(ctx, t, urls)

	if got := probeFailureCascade(ctx, t, sqlDB, a); got != largeCascadeTasks-1 {
		t.Fatalf("probe cascade count = %d, want %d", got, largeCascadeTasks-1)
	}
	commitCtx, cancel := context.WithTimeout(ctx, heartbeatInterval(productionLeaseTTLSeconds))
	defer cancel()
	outcome, err := commitTerminal(commitCtx, sqlDB, a, terminalClaimAttempt)
	requireCommit(t, outcome, err, commitCommitted)

	var failed int
	if err := sqlDB.QueryRowContext(ctx,
		"SELECT count(*) FROM tasks WHERE workflow_id = $1 AND state = 'Failed'", wf).Scan(&failed); err != nil {
		t.Fatalf("count Failed: %v", err)
	}
	if failed != largeCascadeTasks {
		t.Fatalf("Failed Tasks = %d, want %d", failed, largeCascadeTasks)
	}
	if got := readWorkflowStatus(ctx, t, sqlDB, wf); got != "Failed" {
		t.Fatalf("Workflow status = %q, want Failed", got)
	}
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_WorkflowFailedTwice(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	c := claimFailing(ctx, t, sqlDB, wf)
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	d := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	seedEdge(ctx, t, sqlDB, c.taskID, d)
	listen := listenEligible(ctx, t, urls)

	first := failTerminally(ctx, t, sqlDB, wf, a, b, d)
	requireCascaded(t, first, 1)
	requireOnlyStateBecameFailed(ctx, t, sqlDB, first.before[b])
	requireSnapshots(ctx, t, sqlDB, first, d)

	// failTerminally ages the Failed Workflow again before snapshotting it, so the second commit
	// must move updated_at from an hour ago into its own bracket: the re-stamp is observed.
	second := failTerminally(ctx, t, sqlDB, wf, c, d)
	if second.wfBefore.status != "Failed" {
		t.Fatalf("Workflow before the second commit = %+v, want Failed", second.wfBefore)
	}
	requireCascaded(t, second, 1)
	requireOnlyStateBecameFailed(ctx, t, sqlDB, second.before[d])
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_TCI010_StatusReadReportsFailed(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	c := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	seedEdge(ctx, t, sqlDB, b, c)
	listen := listenEligible(ctx, t, urls)

	requireCascaded(t, failTerminally(ctx, t, sqlDB, wf, a, b, c), 2)
	read, err := workflow.Store{}.GetByID(ctx, sqlDB, wf)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if read.Status != workflow.StatusFailed {
		t.Fatalf("status read reports %q, want Failed", read.Status)
	}
	if len(read.Tasks) != 3 {
		t.Fatalf("status read reports %d Tasks, want 3", len(read.Tasks))
	}
	for _, tk := range read.Tasks {
		if tk.State != "Failed" {
			t.Errorf("status read reports Task %s %q, want Failed", tk.ID, tk.State)
		}
	}
	requireNotifications(ctx, t, listen, sqlDB)
}

// ---------------------------------------------------------------------------
// TC-145: sibling success (Story 2 scenario 3), Workflow isolation (Story 3 scenario 4) and
// atomicity (Story 4)
// ---------------------------------------------------------------------------

func TestFailureCascadeIntegration_SiblingSuccessAfterCascade(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	s := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	tt := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	seedEdge(ctx, t, sqlDB, s.taskID, tt)
	listen := listenEligible(ctx, t, urls)

	run := failTerminally(ctx, t, sqlDB, wf, a, b, tt)
	requireCascaded(t, run, 1)
	requireNotifications(ctx, t, listen, sqlDB)

	requireCommitted(ctx, t, sqlDB, s)
	requireOnlyStateBecameEligible(ctx, t, sqlDB, run.before[tt])
	requireNotifications(ctx, t, listen, sqlDB, tt)
	requireOnlyStateBecameFailed(ctx, t, sqlDB, run.before[b])
	if got := readWorkflowStatus(ctx, t, sqlDB, wf); got != "Failed" {
		t.Fatalf("Workflow status = %q, want still Failed", got)
	}
}

func TestFailureCascadeIntegration_OtherWorkflowDoesNotWait(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	x := seedWorkflow(ctx, t, sqlDB)
	seedTask(ctx, t, sqlDB, x, pendingSeed())
	y := seedWorkflow(ctx, t, sqlDB)
	l := claimFailing(ctx, t, sqlDB, y)
	dep := seedTask(ctx, t, sqlDB, y, pendingSeed())
	seedEdge(ctx, t, sqlDB, l.taskID, dep)
	release := holdWorkflowLock(ctx, t, sqlDB, x)

	commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	outcome, err := commitTerminal(commitCtx, sqlDB, l, terminalClaimAttempt)
	requireCommit(t, outcome, err, commitCommitted)
	if got := readTask(ctx, t, sqlDB, dep); got.state != "Failed" {
		t.Errorf("Workflow Y's dependent state = %q, want Failed", got.state)
	}
	if got := readWorkflowStatus(ctx, t, sqlDB, y); got != "Failed" {
		t.Errorf("Workflow Y status = %q, want Failed", got)
	}
	release()
}

func TestFailureCascadeIntegration_RejectedCommitCascadesNothing(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	expireLease(ctx, t, sqlDB, a.taskID)
	listen := listenEligible(ctx, t, urls)
	before := readTaskRows(ctx, t, sqlDB, a.taskID, b)
	wfBefore := readWorkflowRow(ctx, t, sqlDB, wf)

	outcome, err := commitTerminal(ctx, sqlDB, a, terminalClaimAttempt)
	requireCommit(t, outcome, err, commitRejected)

	requireTasksUnchanged(ctx, t, sqlDB, before)
	requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestFailureCascadeIntegration_FailedEvaluationUndoesCommit(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimFailing(ctx, t, sqlDB, wf)
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	if _, err := sqlDB.ExecContext(ctx, installFailingWorkflowUpdate); err != nil {
		t.Fatalf("install failing trigger: %v", err)
	}
	listen := listenEligible(ctx, t, urls)
	before := readTaskRows(ctx, t, sqlDB, a.taskID, b)
	wfBefore := readWorkflowRow(ctx, t, sqlDB, wf)

	outcome, err := commitTerminal(ctx, sqlDB, a, terminalClaimAttempt)
	if outcome != commitFailed || err == nil ||
		!strings.Contains(err.Error(), "evaluate: worker: DAG evaluation: workflow failure") {
		t.Fatalf("commitTerminal() = (%q, %v), want failed at the workflow failure step", outcome, err)
	}
	if row := before[a.taskID]; row.state != "Claimed" || !row.leaseToken.Valid {
		t.Fatalf("A before the commit = %+v, want Claimed with a Lease", row)
	}
	requireTasksUnchanged(ctx, t, sqlDB, before)
	requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
	requireNotifications(ctx, t, listen, sqlDB)

	if _, dropErr := sqlDB.ExecContext(ctx, removeFailingWorkflowUpdate); dropErr != nil {
		t.Fatalf("remove failing trigger: %v", dropErr)
	}
	outcome, err = commitTerminal(ctx, sqlDB, a, terminalClaimAttempt)
	requireCommit(t, outcome, err, commitCommitted)
	requireOnlyStateBecameFailed(ctx, t, sqlDB, before[b])
	if got := readWorkflowStatus(ctx, t, sqlDB, wf); got != "Failed" {
		t.Errorf("Workflow status = %q, want Failed", got)
	}
	requireNotifications(ctx, t, listen, sqlDB)
}

// ---------------------------------------------------------------------------
// TC-147: a running Worker fails a chain end to end (Story 5)
// ---------------------------------------------------------------------------

// awaitWorkflowFailed waits, within SC-005's bound and re-checking on every log entry signalled on
// changed, until GetByID reports wf Failed, then requires every Task Failed.
func awaitWorkflowFailed(ctx context.Context, t *testing.T, sqlDB *sql.DB, changed *broadcast, wf string) {
	t.Helper()
	var read workflow.Workflow
	waitWithin(t, changed, workflowSucceededBound, "Workflow "+wf+" Failed", func() bool {
		var err error
		read, err = workflow.Store{}.GetByID(ctx, sqlDB, wf)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		return read.Status == workflow.StatusFailed
	})
	for _, tk := range read.Tasks {
		if tk.State != "Failed" {
			t.Fatalf("Workflow Failed with Task %s (%s) %q, want every Task Failed", tk.Name, tk.ID, tk.State)
		}
	}
}

func TestFailureCascadeIntegration_DaemonFailsChain(t *testing.T) {
	f := newClaimDaemonIntegration(t)
	withDAGDaemonSeams(f)
	// MAX_TASK_ATTEMPTS 1 (FR-016): the first failure is terminal. Set before Run starts, so no
	// goroutine has read it yet.
	f.d.cfg.MaxTaskAttempts = 1
	// The receiver answers 404 (permanent) for marker A and 200 otherwise. It never fails the test
	// from its handler goroutine: an unreadable marker gets 500, which the test then sees as a
	// request it did not expect.
	var rr *recordingReceiver
	rr = newRecordingReceiver(func(n int, _ *http.Request) (int, string) {
		var body map[string]string
		if err := json.Unmarshal(rr.requests()[n-1].body, &body); err != nil {
			return http.StatusInternalServerError, "unreadable marker"
		}
		if body["s21"] == "A" {
			return http.StatusNotFound, "no"
		}
		return http.StatusOK, "ok"
	})
	srvURL := startReceiver(t, rr)
	ctx := t.Context()
	f.start(t)
	awaitDaemonReady(t, f)

	chain := []markedTask{{name: "A"}, {name: "B", prereqs: []string{"A"}}, {name: "C", prereqs: []string{"B"}}}
	for trial := 1; trial <= daemonTrials; trial++ {
		seen := len(rr.requests())
		wf, ids := submitMarked(ctx, t, f.sqlDB, srvURL, chain)
		awaitWorkflowFailed(ctx, t, f.sqlDB, f.logs.changed, wf)
		waitWithin(t, f.logs.changed, readinessBound, "commit entry of A",
			func() bool { return hasEntry(f.logs, committedAs(ids["A"], "Failed")) })

		if markers := markersFrom(t, rr.requests()[seen:]); !slices.Equal(markers, []string{"A"}) {
			t.Fatalf("trial %d: received markers %q, want exactly [A]", trial, markers)
		}
	}
}
