//go:build integration && concurrency

package worker

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// ---------------------------------------------------------------------------
// TC-94: concurrent claimers (TC-C-001 → TC-01, TC-C-002 → TC-15). Each claimer has its own
// PostgreSQL session (*sql.Conn), released together from a start channel.
// ---------------------------------------------------------------------------

// claimSessions pins n sessions from sqlDB, each with its own identity, closed in t.Cleanup.
func claimSessions(t *testing.T, sqlDB *sql.DB, n int, label string) (conns []*sql.Conn, ids []string) {
	t.Helper()
	conns = make([]*sql.Conn, n)
	ids = make([]string, n)
	for i := range n {
		conn, err := sqlDB.Conn(t.Context())
		if err != nil {
			t.Fatalf("pin session %d: %v", i, err)
		}
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Errorf("close session %d: %v", i, err)
			}
		})
		conns[i] = conn
		ids[i] = fmt.Sprintf("%s-%d-%s", label, i, rand.Text())
	}
	return conns, ids
}

// describeClaimFailure names a deadlock (SQLSTATE 40P01) explicitly.
func describeClaimFailure(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "40P01" {
		return "DEADLOCK (40P01): " + err.Error()
	}
	return err.Error()
}

func TestClaimConcurrency_TCC001_OneEligibleTask(t *testing.T) {
	const claimers, trials = 20, 50
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	conns, ids := claimSessions(t, sqlDB, claimers, "tcc001")

	type outcome struct {
		claimer int
		task    claimedTask
		claimed bool
		err     error
	}
	for trial := 1; trial <= trials; trial++ {
		deleteAllTasks(ctx, t, sqlDB)
		wf := seedWorkflow(ctx, t, sqlDB)
		taskID := seedTask(ctx, t, sqlDB, wf, eligibleSeed(time.Minute))

		start := make(chan struct{})
		results := make(chan outcome, claimers)
		var wg sync.WaitGroup
		for i := range claimers {
			wg.Go(func() {
				<-start
				task, claimed, err := claimTask(ctx, conns[i], ids[i], 30)
				results <- outcome{i, task, claimed, err}
			})
		}
		close(start)
		wg.Wait()
		close(results)

		var winners, none int
		var winner outcome
		for r := range results {
			switch {
			case r.err != nil:
				t.Errorf("trial %d: claimer %d failed: %s", trial, r.claimer, describeClaimFailure(r.err))
			case r.claimed:
				winners++
				winner = r
			default:
				none++
			}
		}
		if winners != 1 || none != claimers-1 {
			t.Fatalf("trial %d: %d claimed, %d none, want 1 and %d", trial, winners, none, claimers-1)
		}
		row := readTask(ctx, t, sqlDB, taskID)
		if winner.task.id != taskID || row.state != "Claimed" ||
			row.workerID.String != ids[winner.claimer] || row.leaseToken.String != winner.task.leaseToken {
			t.Fatalf("trial %d: row %+v, want Claimed by %q with token %q", trial, row, ids[winner.claimer], winner.task.leaseToken)
		}
	}
}

func TestClaimConcurrency_TCC002_DrainPool(t *testing.T) {
	const claimers, trials, tasks = 10, 20, 100
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	conns, ids := claimSessions(t, sqlDB, claimers, "tcc002")

	type claim struct {
		claimer int
		task    claimedTask
	}
	for trial := 1; trial <= trials; trial++ {
		deleteAllTasks(ctx, t, sqlDB)
		wf := seedWorkflow(ctx, t, sqlDB)
		seeded := make(map[string]bool, tasks)
		for i := range tasks {
			seeded[seedTask(ctx, t, sqlDB, wf, eligibleSeed(time.Duration(tasks-i)*time.Second))] = true
		}

		start := make(chan struct{})
		var mu sync.Mutex
		var claims []claim
		var failures []string
		var wg sync.WaitGroup
		for i := range claimers {
			wg.Go(func() {
				<-start
				for {
					task, claimed, err := claimTask(ctx, conns[i], ids[i], 30)
					mu.Lock()
					switch {
					case err != nil:
						failures = append(failures, fmt.Sprintf("claimer %d: %s", i, describeClaimFailure(err)))
					case claimed:
						claims = append(claims, claim{i, task})
					}
					mu.Unlock()
					if err != nil || !claimed {
						return
					}
				}
			})
		}
		close(start)
		wg.Wait()

		if len(failures) != 0 {
			t.Fatalf("trial %d: %d failures: %v", trial, len(failures), failures)
		}
		taskIDs := map[string]bool{}
		tokens := map[string]bool{}
		for _, c := range claims {
			if !seeded[c.task.id] {
				t.Fatalf("trial %d: claimed %s, which this trial did not seed", trial, c.task.id)
			}
			taskIDs[c.task.id] = true
			tokens[c.task.leaseToken] = true
		}
		if len(claims) != tasks || len(taskIDs) != tasks || len(tokens) != tasks {
			t.Fatalf("trial %d: %d claims, %d distinct Tasks, %d distinct tokens, want %d each",
				trial, len(claims), len(taskIDs), len(tokens), tasks)
		}
		for _, c := range claims {
			row := readTask(ctx, t, sqlDB, c.task.id)
			if row.state != "Claimed" || row.workerID.String != ids[c.claimer] || row.leaseToken.String != c.task.leaseToken {
				t.Fatalf("trial %d: row %+v, want Claimed by %q with token %q", trial, row, ids[c.claimer], c.task.leaseToken)
			}
		}
	}
}
