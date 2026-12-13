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

	"cronos/internal/uuid"
	"cronos/internal/workflow"
)

// ---------------------------------------------------------------------------
// DAG evaluation integration harness (021 research R-09): per-test migrated databases, Tasks
// claimed by claimTask and committed by commitSuccess, and task_eligible observed on a dedicated
// LISTEN connection whose counts are proven by a sentinel notification.
// TC-135: TC-I-009 (Story 1). TC-136: atomicity and Workflow isolation (Stories 3 and 4).
// TC-139: running Workers drive a Workflow to Succeeded (Story 5).
// ---------------------------------------------------------------------------

// testResultSuccess is the result payload the DAG integration tests store.
const testResultSuccess = `{}`

// seedEdge inserts one task_edges row: dependent waits on prereq.
func seedEdge(ctx context.Context, t *testing.T, sqlDB *sql.DB, prereq, dependent string) {
	t.Helper()
	if _, err := sqlDB.ExecContext(ctx,
		"INSERT INTO task_edges (prereq_id, dependent_id) VALUES ($1, $2)", prereq, dependent); err != nil {
		t.Fatalf("seed edge %s → %s: %v", prereq, dependent, err)
	}
}

// workflowRow is every column of one Workflow, as text, so rows compare with ==.
type workflowRow struct {
	id, idempotencyKey, status, createdAt, updatedAt string
}

func readWorkflowRow(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string) workflowRow {
	t.Helper()
	var r workflowRow
	err := sqlDB.QueryRowContext(ctx, `
		SELECT id::text, idempotency_key::text, status, created_at::text, updated_at::text
		FROM workflows WHERE id = $1`, wf).Scan(&r.id, &r.idempotencyKey, &r.status, &r.createdAt, &r.updatedAt)
	if err != nil {
		t.Fatalf("read workflow %s: %v", wf, err)
	}
	return r
}

// pendingSeed is a Pending Task.
func pendingSeed() taskSeed { return taskSeed{state: "Pending"} }

// oldestEligibleSeed is an Eligible Task older than any other seeded Task, so the next claim takes
// it.
func oldestEligibleSeed(createdAgo time.Duration) taskSeed {
	return taskSeed{state: "Eligible", createdAgo: createdAgo}
}

// claimExisting claims with claimTask (TTL 30) under a fresh Worker identity, requiring the claim
// to take the already-seeded Task id, and returns its Lease.
func claimExisting(ctx context.Context, t *testing.T, sqlDB *sql.DB, id string) lease {
	t.Helper()
	identity := testIdentity()
	claimed, ok, err := claimTask(ctx, sqlDB, identity, 30)
	if err != nil || !ok || claimed.id != id {
		t.Fatalf("claimTask() = (%q, %v, %v), want the seeded Task %q", claimed.id, ok, err, id)
	}
	return lease{taskID: claimed.id, token: claimed.leaseToken, workerIdentity: identity}
}

// requireCommitted runs commitSuccess for l on sqlDB and requires committed with no error.
func requireCommitted(ctx context.Context, t *testing.T, sqlDB *sql.DB, l lease) {
	t.Helper()
	outcome, err := commitSuccess(ctx, sqlDB, l, 1, testResultSuccess)
	requireCommit(t, outcome, err, commitCommitted)
}

// readTaskRows reads every Task in ids, keyed by id.
func readTaskRows(ctx context.Context, t *testing.T, sqlDB *sql.DB, ids ...string) map[string]taskRow {
	t.Helper()
	out := make(map[string]taskRow, len(ids))
	for _, id := range ids {
		out[id] = readTask(ctx, t, sqlDB, id)
	}
	return out
}

// requireTasksUnchanged fails unless every Task in before still equals its snapshot.
func requireTasksUnchanged(ctx context.Context, t *testing.T, sqlDB *sql.DB, before map[string]taskRow) {
	t.Helper()
	for id, want := range before {
		if got := readTask(ctx, t, sqlDB, id); got != want {
			t.Errorf("Task %s changed:\nbefore %+v\nafter  %+v", id, want, got)
		}
	}
}

// requireOnlyStateBecameEligible fails unless id is Eligible and every other column equals before.
func requireOnlyStateBecameEligible(ctx context.Context, t *testing.T, sqlDB *sql.DB, before taskRow) {
	t.Helper()
	want := before
	want.state = "Eligible"
	if got := readTask(ctx, t, sqlDB, before.id); got != want {
		t.Errorf("Task %s:\n got %+v\nwant %+v (only state changed to Eligible)", before.id, got, want)
	}
}

// ageWorkflow moves wf's updated_at one hour into the Datastore's past, so any write advances it.
func ageWorkflow(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string) {
	t.Helper()
	if _, err := sqlDB.ExecContext(ctx, "UPDATE workflows SET updated_at = NOW() - INTERVAL '1 hour' WHERE id = $1", wf); err != nil {
		t.Fatalf("age workflow: %v", err)
	}
}

// requireWorkflowUnchanged fails unless wf still equals before.
func requireWorkflowUnchanged(ctx context.Context, t *testing.T, sqlDB *sql.DB, before workflowRow) {
	t.Helper()
	if got := readWorkflowRow(ctx, t, sqlDB, before.id); got != before {
		t.Errorf("Workflow %s changed:\nbefore %+v\nafter  %+v", before.id, before, got)
	}
}

// ---------------------------------------------------------------------------
// TC-135: TC-I-009 (Story 1)
// ---------------------------------------------------------------------------

func TestDAGEvaluationIntegration_TCI009_SingleDependent(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	listen := listenEligible(ctx, t, urls)
	bBefore := readTask(ctx, t, sqlDB, b)
	wfBefore := readWorkflowRow(ctx, t, sqlDB, wf)

	requireCommitted(ctx, t, sqlDB, a)

	if got := readTask(ctx, t, sqlDB, a.taskID); got.state != "Succeeded" {
		t.Fatalf("A state = %q, want Succeeded", got.state)
	}
	requireOnlyStateBecameEligible(ctx, t, sqlDB, bBefore)
	requireNotifications(ctx, t, listen, sqlDB, b)
	requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
}

func TestDAGEvaluationIntegration_TCI009_FanIn(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	b := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(2*time.Hour))
	c := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
	d := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, b, d)
	seedEdge(ctx, t, sqlDB, c, d)
	listen := listenEligible(ctx, t, urls)
	dBefore := readTask(ctx, t, sqlDB, d)

	requireCommitted(ctx, t, sqlDB, claimExisting(ctx, t, sqlDB, b))
	requireTasksUnchanged(ctx, t, sqlDB, map[string]taskRow{d: dBefore})
	requireNotifications(ctx, t, listen, sqlDB)

	requireCommitted(ctx, t, sqlDB, claimExisting(ctx, t, sqlDB, c))
	requireOnlyStateBecameEligible(ctx, t, sqlDB, dBefore)
	requireNotifications(ctx, t, listen, sqlDB, d)
}

func TestDAGEvaluationIntegration_TCI009_FanOut(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
	dependents := make([]string, 0, 4)
	before := make(map[string]taskRow)
	for range 4 {
		id := seedTask(ctx, t, sqlDB, wf, pendingSeed())
		seedEdge(ctx, t, sqlDB, a.taskID, id)
		dependents = append(dependents, id)
		before[id] = readTask(ctx, t, sqlDB, id)
	}
	listen := listenEligible(ctx, t, urls)

	requireCommitted(ctx, t, sqlDB, a)

	for _, id := range dependents {
		requireOnlyStateBecameEligible(ctx, t, sqlDB, before[id])
	}
	requireReapNotified(ctx, t, listen, sqlDB, dependents)
}

func TestDAGEvaluationIntegration_TCI009_IneligibleDependentsUnchanged(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
	ids := make([]string, 0, 6)
	for _, state := range []string{"Eligible", "Claimed", "Succeeded", "Failed"} {
		id := seedTask(ctx, t, sqlDB, wf, taskSeed{state: state})
		seedEdge(ctx, t, sqlDB, a.taskID, id)
		ids = append(ids, id)
	}
	failedPrereq := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Failed"})
	blocked := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, blocked)
	seedEdge(ctx, t, sqlDB, failedPrereq, blocked)
	ids = append(ids, failedPrereq, blocked)
	listen := listenEligible(ctx, t, urls)
	before := readTaskRows(ctx, t, sqlDB, ids...)

	requireCommitted(ctx, t, sqlDB, a)

	requireTasksUnchanged(ctx, t, sqlDB, before)
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestDAGEvaluationIntegration_TCI009_NonDependentsUnchanged(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	g := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	u := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	seedEdge(ctx, t, sqlDB, b, g)
	wf2 := seedWorkflow(ctx, t, sqlDB)
	p2 := seedTask(ctx, t, sqlDB, wf2, taskSeed{state: "Succeeded"})
	t2 := seedTask(ctx, t, sqlDB, wf2, pendingSeed())
	seedEdge(ctx, t, sqlDB, p2, t2)
	listen := listenEligible(ctx, t, urls)
	bBefore := readTask(ctx, t, sqlDB, b)
	before := readTaskRows(ctx, t, sqlDB, g, u, p2, t2)
	wfBefore, wf2Before := readWorkflowRow(ctx, t, sqlDB, wf), readWorkflowRow(ctx, t, sqlDB, wf2)

	requireCommitted(ctx, t, sqlDB, a)

	requireOnlyStateBecameEligible(ctx, t, sqlDB, bBefore)
	requireTasksUnchanged(ctx, t, sqlDB, before)
	requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
	requireWorkflowUnchanged(ctx, t, sqlDB, wf2Before)
	requireNotifications(ctx, t, listen, sqlDB, b)
}

func TestDAGEvaluationIntegration_TCI009_NoDependents(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
	other := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	listen := listenEligible(ctx, t, urls)
	before := readTaskRows(ctx, t, sqlDB, other)
	wfBefore := readWorkflowRow(ctx, t, sqlDB, wf)

	requireCommitted(ctx, t, sqlDB, a)

	if got := readTask(ctx, t, sqlDB, a.taskID); got.state != "Succeeded" {
		t.Fatalf("A state = %q, want Succeeded", got.state)
	}
	requireTasksUnchanged(ctx, t, sqlDB, before)
	requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
	requireNotifications(ctx, t, listen, sqlDB)
}

// ---------------------------------------------------------------------------
// TC-136: Workflow isolation (Story 3 scenario 3) and atomicity (Story 4)
// ---------------------------------------------------------------------------

// holdWorkflowLock takes the 021/FR-002 lock on wf in a test transaction, keyed on the Workflow id
// directly, and returns an idempotent release that rolls it back; release also runs in cleanup.
func holdWorkflowLock(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string) (release func()) {
	t.Helper()
	// The transaction outlives the test context, so the cleanup release still rolls it back
	// cleanly after a failure.
	tx, err := sqlDB.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		t.Fatalf("begin lock holder: %v", err)
	}
	res, err := tx.ExecContext(ctx, "SELECT id FROM workflows WHERE id = $1 FOR NO KEY UPDATE", wf)
	if err != nil {
		t.Fatalf("lock workflow %s: %v", wf, err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("lock workflow %s matched %d rows (%v), want 1", wf, n, err)
	}
	released := false
	release = func() {
		if released {
			return
		}
		released = true
		if err := tx.Rollback(); err != nil {
			t.Errorf("release workflow lock: %v", err)
		}
	}
	t.Cleanup(release)
	return release
}

func TestDAGEvaluationIntegration_OtherWorkflowDoesNotWait(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	x := seedWorkflow(ctx, t, sqlDB)
	seedTask(ctx, t, sqlDB, x, pendingSeed())
	y := seedWorkflow(ctx, t, sqlDB)
	l := claimForCommit(ctx, t, sqlDB, y, oldestEligibleSeed(time.Hour))
	release := holdWorkflowLock(ctx, t, sqlDB, x)

	commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	outcome, err := commitSuccess(commitCtx, sqlDB, l, 1, testResultSuccess)
	requireCommit(t, outcome, err, commitCommitted)
	if got := readWorkflowStatus(ctx, t, sqlDB, y); got != "Succeeded" {
		t.Errorf("Workflow Y status = %q, want Succeeded", got)
	}
	release()
}

func TestDAGEvaluationIntegration_NotifiesOnlyOnCommit(t *testing.T) {
	for _, end := range []string{"commit", "rollback"} {
		t.Run(end, func(t *testing.T) {
			urls, sqlDB := newClaimTestDatabase(t)
			ctx := t.Context()
			wf := seedWorkflow(ctx, t, sqlDB)
			a := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
			b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
			seedEdge(ctx, t, sqlDB, a.taskID, b)
			listen := listenEligible(ctx, t, urls)
			before := readTaskRows(ctx, t, sqlDB, a.taskID, b)
			wfBefore := readWorkflowRow(ctx, t, sqlDB, wf)

			tx, err := sqlDB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer func() { _ = tx.Rollback() }()
			res, err := tx.ExecContext(ctx, successCommitStatement, testResultSuccess, a.taskID, a.token, a.workerIdentity)
			if err != nil {
				t.Fatalf("success update: %v", err)
			}
			if n, rowsErr := res.RowsAffected(); rowsErr != nil || n != 1 {
				t.Fatalf("success update matched %d rows (%v), want 1", n, rowsErr)
			}
			got, err := evaluateOnSuccess(ctx, tx, a.taskID)
			if err != nil || got.newlyEligible != 1 {
				t.Fatalf("evaluateOnSuccess() = (%+v, %v), want 1 newly Eligible", got, err)
			}
			requireNotifications(ctx, t, listen, sqlDB)

			if end == "commit" {
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit: %v", err)
				}
				requireNotifications(ctx, t, listen, sqlDB, b)
				requireOnlyStateBecameEligible(ctx, t, sqlDB, before[b])
				return
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			requireNotifications(ctx, t, listen, sqlDB)
			requireTasksUnchanged(ctx, t, sqlDB, before)
			requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
		})
	}
}

func TestDAGEvaluationIntegration_RejectedCommitEvaluatesNothing(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	a := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
	b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
	seedEdge(ctx, t, sqlDB, a.taskID, b)
	expireLease(ctx, t, sqlDB, a.taskID)
	listen := listenEligible(ctx, t, urls)
	before := readTaskRows(ctx, t, sqlDB, a.taskID, b)
	wfBefore := readWorkflowRow(ctx, t, sqlDB, wf)

	outcome, err := commitSuccess(ctx, sqlDB, a, 1, testResultSuccess)
	requireCommit(t, outcome, err, commitRejected)

	requireTasksUnchanged(ctx, t, sqlDB, before)
	requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
	requireNotifications(ctx, t, listen, sqlDB)
}

// The test-only trigger that makes every UPDATE of workflows fail. It is statement-level, so it
// fires even when the completion statement matches no row. Fixed SQL, in the per-test database
// only.
const (
	installFailingWorkflowUpdate = `CREATE FUNCTION cronos_test_fail_workflow_update() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test: workflow update fails'; END $$;
CREATE TRIGGER cronos_test_fail_workflow_update BEFORE UPDATE ON workflows FOR EACH STATEMENT EXECUTE FUNCTION cronos_test_fail_workflow_update()`
	removeFailingWorkflowUpdate = `DROP TRIGGER cronos_test_fail_workflow_update ON workflows;
DROP FUNCTION cronos_test_fail_workflow_update()`
)

func TestDAGEvaluationIntegration_FailedEvaluationUndoesCommit(t *testing.T) {
	for _, withDependent := range []bool{true, false} {
		name := "single Task"
		if withDependent {
			name = "A→B"
		}
		t.Run(name, func(t *testing.T) {
			urls, sqlDB := newClaimTestDatabase(t)
			ctx := t.Context()
			wf := seedWorkflow(ctx, t, sqlDB)
			a := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
			ids := []string{a.taskID}
			var b string
			if withDependent {
				b = seedTask(ctx, t, sqlDB, wf, pendingSeed())
				seedEdge(ctx, t, sqlDB, a.taskID, b)
				ids = append(ids, b)
			}
			if _, err := sqlDB.ExecContext(ctx, installFailingWorkflowUpdate); err != nil {
				t.Fatalf("install failing trigger: %v", err)
			}
			listen := listenEligible(ctx, t, urls)
			before := readTaskRows(ctx, t, sqlDB, ids...)
			wfBefore := readWorkflowRow(ctx, t, sqlDB, wf)

			outcome, err := commitSuccess(ctx, sqlDB, a, 1, testResultSuccess)
			if outcome != commitFailed || err == nil ||
				!strings.Contains(err.Error(), "evaluate") || !strings.Contains(err.Error(), "completion") {
				t.Fatalf("commitSuccess() = (%q, %v), want failed at the completion step", outcome, err)
			}
			if row := before[a.taskID]; row.state != "Claimed" || !row.leaseToken.Valid || row.resultPayload.Valid {
				t.Fatalf("A before the commit = %+v, want Claimed with a Lease and no result", row)
			}
			requireTasksUnchanged(ctx, t, sqlDB, before)
			requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
			requireNotifications(ctx, t, listen, sqlDB)

			if _, err := sqlDB.ExecContext(ctx, removeFailingWorkflowUpdate); err != nil {
				t.Fatalf("remove failing trigger: %v", err)
			}
			requireCommitted(ctx, t, sqlDB, a)
			if withDependent {
				requireOnlyStateBecameEligible(ctx, t, sqlDB, before[b])
				requireNotifications(ctx, t, listen, sqlDB, b)
				requireWorkflowUnchanged(ctx, t, sqlDB, wfBefore)
				return
			}
			if got := readWorkflowStatus(ctx, t, sqlDB, wf); got != "Succeeded" {
				t.Errorf("Workflow status = %q, want Succeeded", got)
			}
			requireNotifications(ctx, t, listen, sqlDB)
		})
	}
}

// ---------------------------------------------------------------------------
// TC-139: running Workers drive a Workflow to Succeeded (Story 5)
// ---------------------------------------------------------------------------

const (
	// daemonTrials is FR-016's trial count per case.
	daemonTrials = 10
	// workflowSucceededBound is SC-005's bound from submission to Workflow Succeeded.
	workflowSucceededBound = 10 * time.Second
)

// withDAGDaemonSeams wires f as TC-130 does: renewals never fire and webhook retries are immediate.
// The sweep ticker of newClaimDaemonIntegration is never fired, so only notifications wake f.
func withDAGDaemonSeams(f *claimDaemonIntegration) {
	f.d.newHeartbeatTicker = newFakeRetryTimers().factory
	f.d.webhooks.newRetryTimer = (&immediateTimers{}).factory
}

func hasEntry(logs *logStore, pred func(recordedEntry) bool) bool {
	return slices.ContainsFunc(logs.snapshot(), pred)
}

// awaitDaemonReady waits for f's listener and its establishment wake's claim attempt, so no wake is
// spent before a Workflow exists.
func awaitDaemonReady(t *testing.T, f *claimDaemonIntegration) {
	t.Helper()
	f.logs.waitForMessage(t, "worker listener established")
	waitWithin(t, f.logs.changed, readinessBound, "establishment wake claim attempt",
		func() bool { return hasEntry(f.logs, wakeNoneAttempt) })
}

// markedTask is one Task of a submitted Workflow: its name, which is also its payload marker, and
// its prerequisites' names.
type markedTask struct {
	name    string
	prereqs []string
}

// markedWebhook is the S-17 webhook description a marked Task carries.
type markedWebhook struct {
	URL    string            `json:"url"`
	Method string            `json:"method"`
	Body   map[string]string `json:"body"`
}

// submitMarked submits tasks through the S-09/S-10 submission store, each Task's webhook body
// carrying {"s21":<name>}, and returns the Workflow id and each Task's id by name.
func submitMarked(ctx context.Context, t *testing.T, sqlDB *sql.DB, receiverURL string, tasks []markedTask) (wfID string, ids map[string]string) {
	t.Helper()
	in := workflow.NewWorkflow{IdempotencyKey: uuid.NewV4()}
	for _, mt := range tasks {
		payload, err := json.Marshal(markedWebhook{
			URL: receiverURL + "/hook", Method: http.MethodPost, Body: map[string]string{"s21": mt.name},
		})
		if err != nil {
			t.Fatalf("encode payload: %v", err)
		}
		in.Tasks = append(in.Tasks, workflow.NewTask{
			TaskDefinition: workflow.TaskDefinition{ID: mt.name, Prerequisites: mt.prereqs},
			Payload:        payload,
		})
	}
	wf, created, err := workflow.NewService(sqlDB).Submit(ctx, in)
	if err != nil || !created {
		t.Fatalf("Submit() = (created %v, %v), want a new Workflow", created, err)
	}
	ids = make(map[string]string, len(wf.Tasks))
	for _, tk := range wf.Tasks {
		ids[tk.Name] = tk.ID
	}
	return wf.ID, ids
}

// awaitWorkflowSucceeded waits, within SC-005's bound and re-checking on every log entry signalled
// on changed, until GetByID reports wf Succeeded, then requires every Task Succeeded.
func awaitWorkflowSucceeded(ctx context.Context, t *testing.T, sqlDB *sql.DB, changed *broadcast, wf string) {
	t.Helper()
	var read workflow.Workflow
	waitWithin(t, changed, workflowSucceededBound, "Workflow "+wf+" Succeeded", func() bool {
		var err error
		read, err = workflow.Store{}.GetByID(ctx, sqlDB, wf)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		return read.Status == workflow.StatusSucceeded
	})
	for _, tk := range read.Tasks {
		if tk.State != "Succeeded" {
			t.Fatalf("Workflow Succeeded with Task %s (%s) %q, want every Task Succeeded", tk.Name, tk.ID, tk.State)
		}
	}
}

// markersFrom returns the s21 marker of each request, in arrival order.
func markersFrom(t *testing.T, reqs []receivedRequest) []string {
	t.Helper()
	out := make([]string, len(reqs))
	for i, r := range reqs {
		var body map[string]string
		if err := json.Unmarshal(r.body, &body); err != nil {
			t.Fatalf("request %d body %q is not a marker: %v", i, r.body, err)
		}
		out[i] = body["s21"]
	}
	return out
}

// requireOneRequestPerMarker fails unless markers holds each of want exactly once and nothing else.
func requireOneRequestPerMarker(t *testing.T, markers []string, want ...string) {
	t.Helper()
	if got, sorted := slices.Sorted(slices.Values(markers)), slices.Sorted(slices.Values(want)); !slices.Equal(got, sorted) {
		t.Fatalf("received markers %q, want each of %q exactly once", markers, want)
	}
}

func TestDAGEvaluationIntegration_DaemonRunsChain(t *testing.T) {
	f := newClaimDaemonIntegration(t)
	withDAGDaemonSeams(f)
	rr := newRecordingReceiver(statusSequence(http.StatusOK))
	srvURL := startReceiver(t, rr)
	ctx := t.Context()
	f.start(t)
	awaitDaemonReady(t, f)

	chain := []markedTask{{name: "A"}, {name: "B", prereqs: []string{"A"}}, {name: "C", prereqs: []string{"B"}}}
	for trial := 1; trial <= daemonTrials; trial++ {
		seen := len(rr.requests())
		wf, ids := submitMarked(ctx, t, f.sqlDB, srvURL, chain)
		awaitWorkflowSucceeded(ctx, t, f.sqlDB, f.logs.changed, wf)
		waitWithin(t, f.logs.changed, readinessBound, "commit entry of C",
			func() bool { return hasEntry(f.logs, committedAs(ids["C"], "Succeeded")) })

		markers := markersFrom(t, rr.requests()[seen:])
		if !slices.Equal(markers, []string{"A", "B", "C"}) {
			t.Fatalf("trial %d: received markers %q, want exactly [A B C] in that order", trial, markers)
		}
	}
}

func TestDAGEvaluationIntegration_DaemonsRunDiamond(t *testing.T) {
	f1 := newClaimDaemonIntegration(t)
	f2 := newClaimDaemonOn(t, f1.urls, f1.sqlDB)
	withDAGDaemonSeams(f1)
	withDAGDaemonSeams(f2)
	if f1.d.workerIdentity == f2.d.workerIdentity {
		t.Fatalf("both Daemons have Worker identity %q, want distinct ones", f1.d.workerIdentity)
	}
	// One broadcast wakes on every entry of both Daemons; set before either starts, so no goroutine
	// has read the field yet.
	f2.logs.changed = f1.logs.changed
	rr := newRecordingReceiver(statusSequence(http.StatusOK))
	srvURL := startReceiver(t, rr)
	ctx := t.Context()
	f1.start(t)
	f2.start(t)
	awaitDaemonReady(t, f1)
	awaitDaemonReady(t, f2)

	diamond := []markedTask{
		{name: "A"},
		{name: "B", prereqs: []string{"A"}},
		{name: "C", prereqs: []string{"A"}},
		{name: "D", prereqs: []string{"B", "C"}},
	}
	for trial := 1; trial <= daemonTrials; trial++ {
		seen := len(rr.requests())
		wf, ids := submitMarked(ctx, t, f1.sqlDB, srvURL, diamond)
		awaitWorkflowSucceeded(ctx, t, f1.sqlDB, f1.logs.changed, wf)
		committedD := committedAs(ids["D"], "Succeeded")
		waitWithin(t, f1.logs.changed, readinessBound, "commit entry of D",
			func() bool { return hasEntry(f1.logs, committedD) || hasEntry(f2.logs, committedD) })

		markers := markersFrom(t, rr.requests()[seen:])
		requireOneRequestPerMarker(t, markers, "A", "B", "C", "D")
		at := func(m string) int { return slices.Index(markers, m) }
		if at("A") > at("B") || at("A") > at("C") || at("D") < at("B") || at("D") < at("C") {
			t.Fatalf("trial %d: received markers %q, want A before B and C, and D after both", trial, markers)
		}
	}
}
