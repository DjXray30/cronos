//go:build integration && concurrency

package worker

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"cronos/internal/task"
	"cronos/internal/workflow"
)

// ---------------------------------------------------------------------------
// TC-137: TC-C-004 → TC-26 (Succeeded half): the last Task's success commit sets the Workflow
// Succeeded. TC-138: concurrent success commits in one Workflow take turns on the Workflow lock,
// so fan-in and completion always advance exactly once, and success commits racing retry and
// terminal commits never deadlock.
// ---------------------------------------------------------------------------

const (
	// dagConcurrencyTrials is FR-015's trial count per case.
	dagConcurrencyTrials = 50
	// dagCommitGuard bounds each racing commit, so a deadlock fails the trial. It is a failure
	// guard only.
	dagCommitGuard = 10 * time.Second
)

// claimExistingAs claims as identity, requiring the claim to take the already-seeded Task id.
func claimExistingAs(ctx context.Context, t *testing.T, sqlDB *sql.DB, id, identity string) lease {
	t.Helper()
	claimed, ok, err := claimTask(ctx, sqlDB, identity, 30)
	if err != nil || !ok || claimed.id != id {
		t.Fatalf("claimTask(%s) = (%q, %v, %v), want the seeded Task %q", identity, claimed.id, ok, err, id)
	}
	return lease{taskID: claimed.id, token: claimed.leaseToken, workerIdentity: identity}
}

// requireWorkflowSucceededBetween fails unless wf is Succeeded with t0 <= updated_at <= t1 and
// updated_at later than before's, compared as timestamptz in SQL, and every other column equals
// before's.
func requireWorkflowSucceededBetween(ctx context.Context, t *testing.T, sqlDB *sql.DB, before workflowRow, t0, t1 string) {
	t.Helper()
	var inWindow bool
	if err := sqlDB.QueryRowContext(ctx, `
		SELECT $2::timestamptz <= updated_at AND updated_at <= $3::timestamptz AND updated_at > $4::timestamptz
		FROM workflows WHERE id = $1`, before.id, t0, t1, before.updatedAt).Scan(&inWindow); err != nil {
		t.Fatalf("read workflow updated_at: %v", err)
	}
	got := readWorkflowRow(ctx, t, sqlDB, before.id)
	if got.status != "Succeeded" || !inWindow {
		t.Fatalf("Workflow %+v, want Succeeded with updated_at in [%s, %s] and after %s", got, t0, t1, before.updatedAt)
	}
	want := before
	want.status, want.updatedAt = got.status, got.updatedAt
	if got != want {
		t.Errorf("Workflow columns besides status and updated_at changed:\nbefore %+v\nafter  %+v", before, got)
	}
}

// commitTimed commits l's success and returns the Datastore's NOW() just before and just after.
func commitTimed(ctx context.Context, t *testing.T, sqlDB *sql.DB, l lease) (t0, t1 string) {
	t.Helper()
	t0 = datastoreNow(ctx, t, sqlDB)
	requireCommitted(ctx, t, sqlDB, l)
	return t0, datastoreNow(ctx, t, sqlDB)
}

func TestDAGEvaluationConcurrency_TCC004_WorkflowSucceeded(t *testing.T) {
	t.Run("one-Task Workflow", func(t *testing.T) {
		_, sqlDB := newClaimTestDatabase(t)
		ctx := t.Context()
		wf := seedWorkflow(ctx, t, sqlDB)
		l := claimForCommit(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
		ageWorkflow(ctx, t, sqlDB, wf)
		before := readWorkflowRow(ctx, t, sqlDB, wf)

		t0, t1 := commitTimed(ctx, t, sqlDB, l)
		requireWorkflowSucceededBetween(ctx, t, sqlDB, before, t0, t1)
	})

	t.Run("three-Task Workflow", func(t *testing.T) {
		_, sqlDB := newClaimTestDatabase(t)
		ctx := t.Context()
		wf := seedWorkflow(ctx, t, sqlDB)
		ids := []string{
			seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(3*time.Hour)),
			seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(2*time.Hour)),
			seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour)),
		}
		ageWorkflow(ctx, t, sqlDB, wf)
		before := readWorkflowRow(ctx, t, sqlDB, wf)

		for _, id := range ids[:2] {
			requireCommitted(ctx, t, sqlDB, claimExisting(ctx, t, sqlDB, id))
			requireWorkflowUnchanged(ctx, t, sqlDB, before)
		}
		t0, t1 := commitTimed(ctx, t, sqlDB, claimExisting(ctx, t, sqlDB, ids[2]))
		requireWorkflowSucceededBetween(ctx, t, sqlDB, before, t0, t1)

		read, err := workflow.Store{}.GetByID(ctx, sqlDB, wf)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if read.Status != workflow.StatusSucceeded || len(read.Tasks) != len(ids) {
			t.Fatalf("GetByID = status %q with %d Tasks, want Succeeded with %d", read.Status, len(read.Tasks), len(ids))
		}
		for _, tk := range read.Tasks {
			if tk.State != task.StateSucceeded {
				t.Errorf("Task %s state %q, want Succeeded", tk.ID, tk.State)
			}
		}
	})

	t.Run("Workflow with a Failed Task", func(t *testing.T) {
		_, sqlDB := newClaimTestDatabase(t)
		ctx := t.Context()
		wf := seedWorkflow(ctx, t, sqlDB)
		ids := []string{
			seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(2*time.Hour)),
			seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour)),
		}
		seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Failed"})
		ageWorkflow(ctx, t, sqlDB, wf)
		before := readWorkflowRow(ctx, t, sqlDB, wf)

		for _, id := range ids {
			requireCommitted(ctx, t, sqlDB, claimExisting(ctx, t, sqlDB, id))
		}
		requireWorkflowUnchanged(ctx, t, sqlDB, before)
		if before.status != "Pending" {
			t.Fatalf("Workflow status = %q, want Pending", before.status)
		}
	})
}

// lockRace is two pinned sessions, whose ids double as Worker identities, and their backend pids.
type lockRace struct {
	conns      []*sql.Conn
	identities []string
	pids       []int32
}

// newLockRace pins two sessions and reads each one's backend pid once.
func newLockRace(t *testing.T, sqlDB *sql.DB, label string) lockRace {
	t.Helper()
	ctx := t.Context()
	conns, identities := claimSessions(t, sqlDB, 2, label)
	pids := make([]int32, len(conns))
	for i, conn := range conns {
		if err := conn.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pids[i]); err != nil {
			t.Fatalf("read backend pid of session %d: %v", i, err)
		}
	}
	return lockRace{conns: conns, identities: identities, pids: pids}
}

// awaitLockWaiters polls pg_stat_activity, bounded by readinessBound, until n of pids are waiting
// on a lock.
func awaitLockWaiters(t *testing.T, sqlDB *sql.DB, pids []int32, n int) {
	t.Helper()
	pollUntil(t, "commits waiting on the Workflow lock", func(ctx context.Context) bool {
		var waiting int
		err := sqlDB.QueryRowContext(ctx,
			"SELECT count(*) FROM pg_stat_activity WHERE pid = ANY($1) AND wait_event_type = 'Lock'", pids).Scan(&waiting)
		return err == nil && waiting >= n
	})
}

type raceResult struct {
	outcome commitOutcome
	err     error
}

// commitSuccessesTogether holds wf's lock, starts the success commits of leases[i] on race's
// session i, waits until both are waiting on the lock, releases it and returns both results.
func commitSuccessesTogether(t *testing.T, sqlDB *sql.DB, race lockRace, wf string, leases []lease) []raceResult {
	t.Helper()
	commits := make([]func(ctx context.Context, ds commitDatastore) (commitOutcome, error), len(leases))
	for i, l := range leases {
		commits[i] = func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
			return commitSuccess(ctx, ds, l, 1, testResultSuccess)
		}
	}
	return commitTogetherAtLock(t, sqlDB, race, wf, commits...)
}

// commitTogetherAtLock holds wf's lock, starts commits[i] on race's session i, each under
// dagCommitGuard, waits until all are waiting on the lock, releases it and returns their results.
// Every commit's update has then run before any evaluation, the widest race window.
func commitTogetherAtLock(t *testing.T, sqlDB *sql.DB, race lockRace, wf string,
	commits ...func(ctx context.Context, ds commitDatastore) (commitOutcome, error),
) []raceResult {
	t.Helper()
	ctx := t.Context()
	release := holdWorkflowLock(ctx, t, sqlDB, wf)
	results := make([]raceResult, len(commits))
	var wg sync.WaitGroup
	// If awaitLockWaiters fails the test, these run in LIFO order before t.Cleanup: release the
	// lock so the commits can finish, then wait for them.
	defer wg.Wait()
	defer release()
	for i, commit := range commits {
		wg.Go(func() {
			commitCtx, cancel := context.WithTimeout(ctx, dagCommitGuard)
			defer cancel()
			outcome, err := commit(commitCtx, race.conns[i])
			results[i] = raceResult{outcome, err}
		})
	}
	awaitLockWaiters(t, sqlDB, race.pids, len(commits))
	release()
	wg.Wait()
	return results
}

func requireAllCommitted(t *testing.T, trial int, results []raceResult) {
	t.Helper()
	for i, r := range results {
		if r.outcome != commitCommitted || r.err != nil {
			t.Fatalf("trial %d: commit %d = (%q, %v), want (committed, nil)", trial, i, r.outcome, r.err)
		}
	}
}

func TestDAGEvaluationConcurrency_FanInTrials(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	race := newLockRace(t, sqlDB, "fan-in")
	listen := listenEligible(ctx, t, urls)
	for trial := 1; trial <= dagConcurrencyTrials; trial++ {
		wf := seedWorkflow(ctx, t, sqlDB)
		b := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(2*time.Hour))
		c := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
		d := seedTask(ctx, t, sqlDB, wf, pendingSeed())
		seedEdge(ctx, t, sqlDB, b, d)
		seedEdge(ctx, t, sqlDB, c, d)
		leases := []lease{
			claimExistingAs(ctx, t, sqlDB, b, race.identities[0]),
			claimExistingAs(ctx, t, sqlDB, c, race.identities[1]),
		}

		requireAllCommitted(t, trial, commitSuccessesTogether(t, sqlDB, race, wf, leases))
		if got := readTask(ctx, t, sqlDB, d); got.state != "Eligible" {
			t.Fatalf("trial %d: D state = %q, want Eligible", trial, got.state)
		}
		requireNotifications(ctx, t, listen, sqlDB, d)
	}
}

func TestDAGEvaluationConcurrency_CompletionTrials(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	race := newLockRace(t, sqlDB, "completion")
	for trial := 1; trial <= dagConcurrencyTrials; trial++ {
		wf := seedWorkflow(ctx, t, sqlDB)
		first := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(2*time.Hour))
		second := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
		leases := []lease{
			claimExistingAs(ctx, t, sqlDB, first, race.identities[0]),
			claimExistingAs(ctx, t, sqlDB, second, race.identities[1]),
		}

		requireAllCommitted(t, trial, commitSuccessesTogether(t, sqlDB, race, wf, leases))
		if got := readWorkflowStatus(ctx, t, sqlDB, wf); got != "Succeeded" {
			t.Fatalf("trial %d: Workflow status = %q, want Succeeded", trial, got)
		}
	}
}

// raceAtBarrier runs both commits on their own session after one start barrier, each under
// dagCommitGuard, and returns their results.
func raceAtBarrier(ctx context.Context, race lockRace, commits ...func(ctx context.Context, ds commitDatastore) (commitOutcome, error)) []raceResult {
	start := make(chan struct{})
	results := make([]raceResult, len(commits))
	var wg sync.WaitGroup
	for i, commit := range commits {
		wg.Go(func() {
			<-start
			commitCtx, cancel := context.WithTimeout(ctx, dagCommitGuard)
			defer cancel()
			outcome, err := commit(commitCtx, race.conns[i])
			results[i] = raceResult{outcome, err}
		})
	}
	close(start)
	wg.Wait()
	return results
}

func TestDAGEvaluationConcurrency_SuccessVsTerminalTrials(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	race := newLockRace(t, sqlDB, "vs-terminal")
	for trial := 1; trial <= dagConcurrencyTrials; trial++ {
		wf := seedWorkflow(ctx, t, sqlDB)
		succeeding := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(2*time.Hour))
		failing := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
		s := claimExistingAs(ctx, t, sqlDB, succeeding, race.identities[0])
		f := claimExistingAs(ctx, t, sqlDB, failing, race.identities[1])

		results := raceAtBarrier(ctx, race,
			func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
				return commitSuccess(ctx, ds, s, 1, testResultSuccess)
			},
			func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
				return commitTerminal(ctx, ds, f, 3)
			},
		)
		requireAllCommitted(t, trial, results)
		if got := readWorkflowStatus(ctx, t, sqlDB, wf); got == "Succeeded" {
			t.Fatalf("trial %d: Workflow status = Succeeded, want it not Succeeded with a Failed Task", trial)
		}
	}
}

func TestDAGEvaluationConcurrency_SuccessVsRetryTrials(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	race := newLockRace(t, sqlDB, "vs-retry")
	listen := listenEligible(ctx, t, urls)
	for trial := 1; trial <= dagConcurrencyTrials; trial++ {
		wf := seedWorkflow(ctx, t, sqlDB)
		succeeding := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(2*time.Hour))
		retrying := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
		s := claimExistingAs(ctx, t, sqlDB, succeeding, race.identities[0])
		r := claimExistingAs(ctx, t, sqlDB, retrying, race.identities[1])
		before := readWorkflowRow(ctx, t, sqlDB, wf)

		results := raceAtBarrier(ctx, race,
			func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
				return commitSuccess(ctx, ds, s, 1, testResultSuccess)
			},
			func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
				return commitRetry(ctx, ds, r, 1)
			},
		)
		requireAllCommitted(t, trial, results)
		requireWorkflowUnchanged(ctx, t, sqlDB, before)
		if got := readTask(ctx, t, sqlDB, retrying); got.state != "Eligible" || !got.nextEligibleAt.Valid {
			t.Fatalf("trial %d: retried Task %+v, want Eligible with next_eligible_at set", trial, got)
		}
		requireReapNotified(ctx, t, listen, sqlDB, []string{retrying})
	}
}
