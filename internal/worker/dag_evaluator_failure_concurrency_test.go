//go:build integration && concurrency

package worker

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// TC-146: a terminal commit racing a success, terminal or retry commit in the same Workflow never
// deadlocks and always leaves a shared dependent Failed and unannounced (022 Story 3 scenarios 1–3,
// FR-015). The success and terminal commits both take the Workflow lock, so scenarios 1 and 2 use
// the lock-waiter gate (plan D-4); the retry takes no Workflow lock, so scenario 3 uses the start
// barrier.
// ---------------------------------------------------------------------------

// failingSeedAt is a Task at its last attempt once claimed, created createdAgo in the past so the
// claims take Tasks in a known order.
func failingSeedAt(createdAgo time.Duration) taskSeed {
	return taskSeed{state: "Eligible", attemptCount: terminalClaimAttempt - 1, createdAgo: createdAgo}
}

func terminalCommitOf(l lease) func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
	return func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
		return commitTerminal(ctx, ds, l, terminalClaimAttempt)
	}
}

func requireTrialFailed(ctx context.Context, t *testing.T, trial int, sqlDB *sql.DB, wf string, ids ...string) {
	t.Helper()
	for _, id := range ids {
		var state string
		if err := sqlDB.QueryRowContext(ctx, "SELECT state FROM tasks WHERE id = $1", id).Scan(&state); err != nil {
			t.Fatalf("trial %d: read Task %s: %v", trial, id, err)
		}
		if state != "Failed" {
			t.Fatalf("trial %d: Task %s state = %q, want Failed", trial, id, state)
		}
	}
	var status string
	if err := sqlDB.QueryRowContext(ctx, "SELECT status FROM workflows WHERE id = $1", wf).Scan(&status); err != nil {
		t.Fatalf("trial %d: read Workflow: %v", trial, err)
	}
	if status != "Failed" {
		t.Fatalf("trial %d: Workflow status = %q, want Failed", trial, status)
	}
}

func TestFailureCascadeConcurrency_TerminalVsSuccessTrials(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	race := newLockRace(t, sqlDB, "terminal-vs-success")
	listen := listenEligible(ctx, t, urls)
	for trial := 1; trial <= dagConcurrencyTrials; trial++ {
		wf := seedWorkflow(ctx, t, sqlDB)
		a := seedTask(ctx, t, sqlDB, wf, failingSeedAt(2*time.Hour))
		b := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
		d := seedTask(ctx, t, sqlDB, wf, pendingSeed())
		seedEdge(ctx, t, sqlDB, a, d)
		seedEdge(ctx, t, sqlDB, b, d)
		failing := claimExistingAs(ctx, t, sqlDB, a, race.identities[0])
		succeeding := claimExistingAs(ctx, t, sqlDB, b, race.identities[1])

		requireAllCommitted(t, trial, commitTogetherAtLock(t, sqlDB, race, wf,
			terminalCommitOf(failing),
			func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
				return commitSuccess(ctx, ds, succeeding, 1, testResultSuccess)
			},
		))
		if got := readTask(ctx, t, sqlDB, b); got.state != "Succeeded" {
			t.Fatalf("trial %d: B state = %q, want Succeeded", trial, got.state)
		}
		requireTrialFailed(ctx, t, trial, sqlDB, wf, d)
		// No notification at all, so none carrying D.
		requireNotifications(ctx, t, listen, sqlDB)
	}
}

func TestFailureCascadeConcurrency_TerminalVsTerminalTrials(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	race := newLockRace(t, sqlDB, "terminal-vs-terminal")
	for trial := 1; trial <= dagConcurrencyTrials; trial++ {
		wf := seedWorkflow(ctx, t, sqlDB)
		a := seedTask(ctx, t, sqlDB, wf, failingSeedAt(2*time.Hour))
		b := seedTask(ctx, t, sqlDB, wf, failingSeedAt(time.Hour))
		d := seedTask(ctx, t, sqlDB, wf, pendingSeed())
		seedEdge(ctx, t, sqlDB, a, d)
		seedEdge(ctx, t, sqlDB, b, d)
		first := claimExistingAs(ctx, t, sqlDB, a, race.identities[0])
		second := claimExistingAs(ctx, t, sqlDB, b, race.identities[1])

		requireAllCommitted(t, trial, commitTogetherAtLock(t, sqlDB, race, wf,
			terminalCommitOf(first), terminalCommitOf(second)))
		requireTrialFailed(ctx, t, trial, sqlDB, wf, a, b, d)
	}
}

func TestFailureCascadeConcurrency_TerminalVsRetryTrials(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	race := newLockRace(t, sqlDB, "terminal-vs-retry")
	listen := listenEligible(ctx, t, urls)
	for trial := 1; trial <= dagConcurrencyTrials; trial++ {
		wf := seedWorkflow(ctx, t, sqlDB)
		a := seedTask(ctx, t, sqlDB, wf, failingSeedAt(2*time.Hour))
		r := seedTask(ctx, t, sqlDB, wf, oldestEligibleSeed(time.Hour))
		b := seedTask(ctx, t, sqlDB, wf, pendingSeed())
		seedEdge(ctx, t, sqlDB, a, b)
		failing := claimExistingAs(ctx, t, sqlDB, a, race.identities[0])
		retrying := claimExistingAs(ctx, t, sqlDB, r, race.identities[1])

		requireAllCommitted(t, trial, raceAtBarrier(ctx, race,
			terminalCommitOf(failing),
			func(ctx context.Context, ds commitDatastore) (commitOutcome, error) {
				return commitRetry(ctx, ds, retrying, 1)
			},
		))
		requireTrialFailed(ctx, t, trial, sqlDB, wf, b)
		if got := readTask(ctx, t, sqlDB, r); got.state != "Eligible" || !got.nextEligibleAt.Valid {
			t.Fatalf("trial %d: retried Task %+v, want Eligible with next_eligible_at set", trial, got)
		}
		requireNotifications(ctx, t, listen, sqlDB, r)
	}
}
