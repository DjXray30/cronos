//go:build integration

package worker

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"cronos/internal/config"
	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// Heartbeat integration harness (016 research R-11): the S-15 per-database harness, with real
// Claimed rows put in place by claimTask. TC-99: renewal against a real Datastore. TC-100:
// Heartbeat pool isolation. TC-101: the running Worker renews and detects Lease loss.
// ---------------------------------------------------------------------------

// setLease runs "UPDATE tasks SET <set> WHERE id = $1" with id as $1 and args as $2…, failing the
// test unless exactly one row matched. set is always a fixed literal from this file.
func setLease(ctx context.Context, t *testing.T, sqlDB *sql.DB, id, set string, args ...any) {
	t.Helper()
	result, err := sqlDB.ExecContext(ctx, "UPDATE tasks SET "+set+" WHERE id = $1", append([]any{id}, args...)...)
	if err != nil {
		t.Fatalf("set lease (%s): %v", set, err)
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("set lease (%s): %d rows matched (%v), want 1", set, n, err)
	}
}

// claimSeeded seeds one Eligible Task, claims it with claimTask (TTL 30) and returns the Lease the
// claim created. Any other Eligible Task in the database must be newer.
func claimSeeded(ctx context.Context, t *testing.T, sqlDB *sql.DB, workflowID string) lease {
	t.Helper()
	id := seedTask(ctx, t, sqlDB, workflowID, eligibleSeed(time.Hour))
	identity := testIdentity()
	task, claimed, err := claimTask(ctx, sqlDB, identity, 30)
	if err != nil || !claimed || task.id != id {
		t.Fatalf("claimTask() = (%q, %v, %v), want the seeded Task %q", task.id, claimed, err, id)
	}
	return lease{taskID: task.id, token: task.leaseToken, workerIdentity: identity}
}

func requireRenewal(ctx context.Context, t *testing.T, ds renewalDatastore, l lease, wantRenewed bool) {
	t.Helper()
	renewed, err := renewLease(ctx, ds, l, 30)
	if err != nil || renewed != wantRenewed {
		t.Fatalf("renewLease() = (%v, %v), want (%v, nil)", renewed, err, wantRenewed)
	}
}

func TestHeartbeatIntegration_RenewalExtendsLease(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	l := claimSeeded(ctx, t, sqlDB, wf)
	other := seedTask(ctx, t, sqlDB, wf, eligibleSeed(time.Minute))
	setLease(ctx, t, sqlDB, l.taskID, "expires_at = NOW() + $2::interval", "2 seconds")
	before, otherBefore := readTask(ctx, t, sqlDB, l.taskID), readTask(ctx, t, sqlDB, other)

	requireRenewal(ctx, t, sqlDB, l, true)

	var within bool
	if err := sqlDB.QueryRowContext(ctx,
		"SELECT abs(extract(epoch FROM expires_at - (NOW() + interval '30 seconds'))) < 1 FROM tasks WHERE id = $1",
		l.taskID).Scan(&within); err != nil {
		t.Fatalf("read expires_at: %v", err)
	}
	if !within {
		t.Error("expires_at is not within 1 s of NOW() + LEASE_TTL_SECONDS")
	}
	after := readTask(ctx, t, sqlDB, l.taskID)
	if after.expires == before.expires {
		t.Error("expires_at unchanged by the renewal")
	}
	after.expires = before.expires
	if after != before {
		t.Errorf("renewal changed a column other than expires_at:\n before %+v\n after  %+v", before, after)
	}
	if got := readTask(ctx, t, sqlDB, other); got != otherBefore {
		t.Errorf("renewal changed another Task:\n before %+v\n after  %+v", otherBefore, got)
	}
}

func TestHeartbeatIntegration_LapsedLeaseStillHeld(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	l := claimSeeded(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB))
	setLease(ctx, t, sqlDB, l.taskID, "expires_at = NOW() + $2::interval", "-5 seconds")

	requireRenewal(ctx, t, sqlDB, l, true)

	var ahead bool
	if err := sqlDB.QueryRowContext(ctx,
		"SELECT expires_at > NOW() + interval '20 seconds' FROM tasks WHERE id = $1", l.taskID).Scan(&ahead); err != nil {
		t.Fatalf("read expires_at: %v", err)
	}
	if !ahead {
		t.Error("lapsed Lease was not extended")
	}
}

func TestHeartbeatIntegration_RenewsWithMainPoolExhausted(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	l := claimSeeded(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB))
	pools, err := db.Open(ctx, &config.Config{DatabaseURL: urls.pool, DBMaxOpenConns: 2})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if cerr := pools.Close(); cerr != nil {
			t.Errorf("close pools: %v", cerr)
		}
	})
	for range 2 {
		conn, err := pools.Main.Conn(ctx)
		if err != nil {
			t.Fatalf("hold Main connection: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
	}
	// RK-6: assert the size db.Open gave Main as well as its use, so a sizing change fails loudly
	// instead of passing vacuously.
	if stats := pools.Main.Stats(); stats.MaxOpenConnections != 2 || stats.InUse != stats.MaxOpenConnections {
		t.Fatalf("Main pool max open = %d, in use = %d; want 2 and 2 (exhausted)", stats.MaxOpenConnections, stats.InUse)
	}

	renewalCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	requireRenewal(renewalCtx, t, pools.Heartbeat, l, true)
}

func TestHeartbeatIntegration_LeaseLostChangesNothing(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t) // skips here, before any subtest, without a Datastore
	cases := []struct {
		name  string
		edits []string
	}{
		{"token differs", []string{"lease_token = gen_random_uuid()"}},
		{"worker differs", []string{"worker_id = 'other-worker'"}},
		{"both differ", []string{"lease_token = gen_random_uuid()", "worker_id = 'other-worker'"}},
		{"lease cleared", []string{"state = 'Eligible', lease_token = NULL, worker_id = NULL, expires_at = NULL"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			deleteAllTasks(ctx, t, sqlDB)
			l := claimSeeded(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB))
			for _, set := range tc.edits {
				setLease(ctx, t, sqlDB, l.taskID, set)
			}
			before := readTask(ctx, t, sqlDB, l.taskID)
			requireRenewal(ctx, t, sqlDB, l, false)
			if after := readTask(ctx, t, sqlDB, l.taskID); after != before {
				t.Errorf("Lease-lost renewal changed the row:\n before %+v\n after  %+v", before, after)
			}
		})
	}
}

func TestHeartbeatIntegration_DaemonRenewsAndDetectsLeaseLoss(t *testing.T) {
	f := newClaimDaemonIntegration(t)
	tickers := newFakeRetryTimers()
	step := newStepRecorder(true)
	f.d.newHeartbeatTicker = tickers.factory
	f.d.handleClaimedTask = step.step
	f.d.wake = make(chan struct{}) // S-13 off switch: the sweep is the only trigger.
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, f.sqlDB)
	id := seedTask(ctx, t, f.sqlDB, wf, eligibleSeed(time.Minute))
	stop := f.start(t)
	// Registered after start's own cleanup, so it runs first: a failure before the step exits
	// releases it, and stop's drain cannot wait on a blocked step forever.
	t.Cleanup(func() { close(step.release) })
	f.ticker.fire()

	waitClosed := func(ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(readinessBound):
			t.Fatalf("%s: not reached within %s", what, readinessBound)
		}
	}
	waitClosed(step.entered, "downstream step entered")
	waitWithin(t, tickers.created.changed, readinessBound, "heartbeat ticker created",
		func() bool { return tickers.created.Load() >= 1 })

	setLease(ctx, t, f.sqlDB, id, "expires_at = NOW() + $2::interval", "2 seconds")
	tickers.fire()
	pollUntil(t, readinessBound, "Lease renewed by the heartbeat", func(ctx context.Context) bool {
		var ahead bool
		err := f.sqlDB.QueryRowContext(ctx,
			"SELECT expires_at > NOW() + interval '20 seconds' FROM tasks WHERE id = $1", id).Scan(&ahead)
		return err == nil && ahead
	})

	setLease(ctx, t, f.sqlDB, id, "lease_token = gen_random_uuid()")
	tickers.fire()
	waitClosed(step.ctxDone, "heartbeat-derived context ended")
	if cause := step.ctxCause(); !errors.Is(cause, errLeaseLost) {
		t.Errorf("cause = %v, want errLeaseLost", cause)
	}
	f.logs.waitForMessageCountWithin(t, msgLeaseLost, 1, readinessBound)
	waitClosed(step.exited, "downstream step returned")
	stop()
	var entries []recordedEntry
	for _, e := range f.logs.snapshot() {
		if e.msg == msgLeaseLost {
			entries = append(entries, e)
		}
	}
	if len(entries) != 1 || entries[0].attrs["task_id"] != any(id) || entries[0].attrs["workflow_id"] != any(wf) {
		t.Errorf("%q entries = %+v, want one with task_id=%s and workflow_id=%s", msgLeaseLost, entries, id, wf)
	}
}
