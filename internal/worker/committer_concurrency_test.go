//go:build integration && concurrency

package worker

import (
	"context"
	"database/sql"
	"sync"
	"testing"
)

// ---------------------------------------------------------------------------
// TC-116: TC-C-003 → TC-03. A Worker whose Lease has expired or been reclaimed commits nothing on
// any path (success, retry, terminal), alone or racing the Lease's new holder. Expiry and
// reclamation use the Datastore's clock, by direct SQL.
// ---------------------------------------------------------------------------

// staleResultJSON is the result Worker A tries to store.
const staleResultJSON = `{"status_code":200,"body":"stale","body_truncated":false}`

// claimAs claims the oldest Eligible Task as identity, requiring a claim.
func claimAs(ctx context.Context, t *testing.T, sqlDB *sql.DB, identity string) (l lease, attemptCount int) {
	t.Helper()
	claimed, ok, err := claimTask(ctx, sqlDB, identity, 30)
	if err != nil || !ok {
		t.Fatalf("claimTask(%s) = (%v, %v), want a claim", identity, ok, err)
	}
	return lease{taskID: claimed.id, token: claimed.leaseToken, workerIdentity: identity}, claimed.attemptCount
}

// staleCommit is one commit path as Worker A runs it.
type staleCommit struct {
	name string
	run  func(ctx context.Context, ds commitDatastore, l lease, n int) (commitOutcome, error)
}

func staleCommits() []staleCommit {
	return []staleCommit{
		{"success", func(ctx context.Context, ds commitDatastore, l lease, n int) (commitOutcome, error) {
			return commitSuccess(ctx, ds, l, n, staleResultJSON)
		}},
		{"retry", commitRetry},
		{"terminal", commitTerminal},
	}
}

func TestCommitConcurrency_TCC003_StaleCommitRejected(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	identityA, identityB := "worker-A", "worker-B"
	scenarios := []struct {
		name string
		// arrange claims the seeded Task as A, makes A's Lease stale and returns A's Lease and
		// attempt count.
		arrange func(ctx context.Context, t *testing.T) (lease, int)
	}{
		{"reclaimed_and_claimed_by_B", func(ctx context.Context, t *testing.T) (lease, int) {
			t.Helper()
			a, n := claimAs(ctx, t, sqlDB, identityA)
			expireLease(ctx, t, sqlDB, a.taskID)
			reclaimLikeReaper(ctx, t, sqlDB, a.taskID)
			claimAs(ctx, t, sqlDB, identityB)
			return a, n
		}},
		{"expired_not_reclaimed", func(ctx context.Context, t *testing.T) (lease, int) {
			t.Helper()
			a, n := claimAs(ctx, t, sqlDB, identityA)
			expireLease(ctx, t, sqlDB, a.taskID)
			return a, n
		}},
		{"after_B_succeeded", func(ctx context.Context, t *testing.T) (lease, int) {
			t.Helper()
			a, n := claimAs(ctx, t, sqlDB, identityA)
			expireLease(ctx, t, sqlDB, a.taskID)
			reclaimLikeReaper(ctx, t, sqlDB, a.taskID)
			b, bn := claimAs(ctx, t, sqlDB, identityB)
			outcome, err := commitSuccess(ctx, sqlDB, b, bn, `{"status_code":200,"body":"B","body_truncated":false}`)
			requireCommit(t, outcome, err, commitCommitted)
			return a, n
		}},
		{"same_identity_new_token", func(ctx context.Context, t *testing.T) (lease, int) {
			t.Helper()
			a, n := claimAs(ctx, t, sqlDB, identityA)
			expireLease(ctx, t, sqlDB, a.taskID)
			reclaimLikeReaper(ctx, t, sqlDB, a.taskID)
			again, _ := claimAs(ctx, t, sqlDB, identityA)
			if again.token == a.token {
				t.Fatal("re-claim kept the old Lease token")
			}
			return a, n
		}},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			ctx := t.Context()
			deleteAllTasks(ctx, t, sqlDB)
			seedTask(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), eligibleSeedAt(0))
			a, n := sc.arrange(ctx, t)
			listen := listenEligible(ctx, t, urls)
			snapshot := readTask(ctx, t, sqlDB, a.taskID)

			for _, sc := range staleCommits() {
				outcome, err := sc.run(ctx, sqlDB, a, n)
				if outcome != commitRejected || err != nil {
					t.Fatalf("%s: A's stale commit = (%q, %v), want (rejected, nil)", sc.name, outcome, err)
				}
				if got := readTask(ctx, t, sqlDB, a.taskID); got != snapshot {
					t.Fatalf("%s: stale commit changed the row:\n before %+v\n after  %+v", sc.name, snapshot, got)
				}
			}
			requireNotifications(ctx, t, listen, sqlDB)
		})
	}
}

func TestCommitConcurrency_TCC003_RaceTrials(t *testing.T) {
	const trials, staleWorkers = 50, 10
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	racePool, err := sql.Open("pgx", urls.pool)
	if err != nil {
		t.Fatalf("open race pool: %v", err)
	}
	t.Cleanup(func() { _ = racePool.Close() })
	racePool.SetMaxOpenConns(1 + staleWorkers)
	conns, _ := claimSessions(t, racePool, 1+staleWorkers, "tcc003")
	listen := listenEligible(ctx, t, urls)
	paths := staleCommits()
	const resultB = `{"status_code":200,"body":"B wins","body_truncated":false}`

	type result struct {
		worker  int
		outcome commitOutcome
		err     error
	}
	for trial := 1; trial <= trials; trial++ {
		wf := seedWorkflow(ctx, t, sqlDB)
		seedTask(ctx, t, sqlDB, wf, eligibleSeedAt(0))
		a, n := claimAs(ctx, t, sqlDB, "worker-A")
		expireLease(ctx, t, sqlDB, a.taskID)
		reclaimLikeReaper(ctx, t, sqlDB, a.taskID)
		b, bn := claimAs(ctx, t, sqlDB, "worker-B")

		start := make(chan struct{})
		results := make(chan result, 1+staleWorkers)
		var wg sync.WaitGroup
		wg.Add(1 + staleWorkers)
		go func() {
			defer wg.Done()
			<-start
			outcome, err := commitSuccess(ctx, conns[0], b, bn, resultB)
			results <- result{0, outcome, err}
		}()
		for i := 1; i <= staleWorkers; i++ {
			path := paths[(i-1)%len(paths)]
			go func() {
				defer wg.Done()
				<-start
				outcome, err := path.run(ctx, conns[i], a, n)
				results <- result{i, outcome, err}
			}()
		}
		close(start)
		wg.Wait()
		close(results)

		committed, rejected := 0, 0
		for r := range results {
			if r.err != nil {
				t.Fatalf("trial %d: worker %d commit error: %v", trial, r.worker, r.err)
			}
			switch {
			case r.worker == 0 && r.outcome == commitCommitted:
				committed++
			case r.worker != 0 && r.outcome == commitRejected:
				rejected++
			default:
				t.Fatalf("trial %d: worker %d outcome %q", trial, r.worker, r.outcome)
			}
		}
		if committed != 1 || rejected != staleWorkers {
			t.Fatalf("trial %d: %d committed and %d rejected, want 1 and %d", trial, committed, rejected, staleWorkers)
		}
		row := readTask(ctx, t, sqlDB, a.taskID)
		if row.state != "Succeeded" || !row.resultPayload.Valid || !jsonEqual(t, []byte(row.resultPayload.String), []byte(resultB)) ||
			row.workerID.String != "worker-B" {
			t.Fatalf("trial %d: row %+v, want B's Succeeded with B's result", trial, row)
		}
		requireNotifications(ctx, t, listen, sqlDB)
	}
}
