//go:build integration

package worker

import (
	"context"
	"database/sql"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"cronos/internal/config"
	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// Active Reaper integration harness (020 research R-12): per-test migrated databases, expired
// Leases created by SQL on the Datastore clock, and notifications observed on a dedicated LISTEN
// connection whose absence or count is proven by a sentinel or barrier, never by waiting.
// TC-128: the statement and pass against a real Datastore. TC-129: TC-I-008 → TC-02.
// TC-130: a production Daemon reclaims an expired Lease end to end.
// ---------------------------------------------------------------------------

// reapTestHolder is the Worker identity holding every seeded expired Lease.
const reapTestHolder = "reaper-test-holder"

// seedExpiredClaimed inserts n Claimed Tasks held by reapTestHolder whose Leases expired 1..n seconds ago
// on the Datastore clock, in one statement, and returns their ids earliest expiry first: the order
// a reap step takes them.
func seedExpiredClaimed(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string, n int) []string {
	t.Helper()
	rows, err := sqlDB.QueryContext(ctx, `
		WITH seeded AS (
		    INSERT INTO tasks (workflow_id, name, state, payload, attempt_count, worker_id, lease_token, expires_at)
		    SELECT $1, 'task', 'Claimed', '{}'::jsonb, 1, $2, gen_random_uuid(), NOW() - g * INTERVAL '1 second'
		    FROM generate_series($3::int, 1, -1) AS g
		    RETURNING id, expires_at
		)
		SELECT id::text FROM seeded ORDER BY expires_at ASC`, wf, reapTestHolder, n)
	if err != nil {
		t.Fatalf("seed expired Claimed Tasks: %v", err)
	}
	defer func() { _ = rows.Close() }()
	ids := make([]string, 0, n)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan seeded id: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil || len(ids) != n {
		t.Fatalf("seeded %d Tasks (%v), want %d", len(ids), err, n)
	}
	return ids
}

// newReapPassDaemon returns a production Daemon, Initialized on its own pools for urls and never
// Run, so a test can call its production runReapPass directly.
func newReapPassDaemon(t *testing.T, urls listenerTestURLs) *Daemon {
	t.Helper()
	pools, err := db.Open(t.Context(), &config.Config{DatabaseURL: urls.pool, DBMaxOpenConns: 2})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if cerr := pools.Close(); cerr != nil {
			t.Errorf("close pools: %v", cerr)
		}
	})
	logger, _ := newRecordingLogger()
	d := New()
	cfg := validConfig()
	cfg.DatabaseURL = urls.pool
	if err := d.Init(cfg, pools, logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return d
}

// requireReapNotified fails unless the task_eligible payloads listen received before a sentinel
// sent from sqlDB are exactly want, in any order, with no duplicate.
func requireReapNotified(ctx context.Context, t *testing.T, listen *pgx.Conn, sqlDB *sql.DB, want []string) {
	t.Helper()
	requireSameIDSet(t, eligibleNotificationsUntilSentinel(ctx, t, listen, sqlDB), want)
}

// requireSameIDSet fails unless got and want hold the same ids, and got has no duplicate.
func requireSameIDSet(t *testing.T, got, want []string) {
	t.Helper()
	seen := make(map[string]bool, len(got))
	for _, id := range got {
		if seen[id] {
			t.Fatalf("id %s notified more than once", id)
		}
		seen[id] = true
	}
	if len(got) != len(want) {
		t.Fatalf("%d ids notified, want %d", len(got), len(want))
	}
	for _, id := range want {
		if !seen[id] {
			t.Fatalf("id %s not notified", id)
		}
	}
}

// requireReaped fails unless every id is Eligible with no Lease token or Worker identity.
func requireReaped(ctx context.Context, t *testing.T, sqlDB *sql.DB, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if row := readTask(ctx, t, sqlDB, id); row.state != "Eligible" || row.leaseToken.Valid || row.workerID.Valid {
			t.Fatalf("Task %s = %+v, want Eligible with NULL lease_token and worker_id", id, row)
		}
	}
}

// ---------------------------------------------------------------------------
// TC-128: US-1 AS 2–3
// ---------------------------------------------------------------------------

func TestReapIntegration_SelectionOnlyExpiredClaimed(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	listen := listenEligible(ctx, t, urls)

	unexpired := seedExpiredClaimed(ctx, t, sqlDB, wf, 1)[0]
	setLease(ctx, t, sqlDB, unexpired, "expires_at = NOW() + INTERVAL '1 hour'")
	others := make([]string, 0, 4)
	for _, state := range []string{"Pending", "Eligible", "Succeeded", "Failed"} {
		id := seedTask(ctx, t, sqlDB, wf, taskSeed{state: state, createdAgo: time.Minute})
		setLease(ctx, t, sqlDB, id, "expires_at = NOW() - INTERVAL '1 minute'")
		others = append(others, id)
	}
	snapshot := make(map[string]taskRow)
	for _, id := range append([]string{unexpired}, others...) {
		snapshot[id] = readTask(ctx, t, sqlDB, id)
	}
	requireUnchanged := func(ids ...string) {
		t.Helper()
		for _, id := range ids {
			if row := readTask(ctx, t, sqlDB, id); row != snapshot[id] {
				t.Fatalf("Task %s changed:\n before %+v\n after  %+v", id, snapshot[id], row)
			}
		}
	}

	d := newReapPassDaemon(t, urls)
	if reaped, err := d.runReapPass(ctx); err != nil || reaped != 0 {
		t.Fatalf("runReapPass = (%d, %v), want (0, nil)", reaped, err)
	}
	requireUnchanged(append([]string{unexpired}, others...)...)
	requireReapNotified(ctx, t, listen, sqlDB, nil)

	// The unexpired Lease lapses (moved by SQL, no notification): the next pass reaps it.
	setLease(ctx, t, sqlDB, unexpired, "expires_at = NOW() - INTERVAL '1 second'")
	if reaped, err := d.runReapPass(ctx); err != nil || reaped != 1 {
		t.Fatalf("runReapPass = (%d, %v), want (1, nil)", reaped, err)
	}
	requireReaped(ctx, t, sqlDB, unexpired)
	requireReapNotified(ctx, t, listen, sqlDB, []string{unexpired})
	requireUnchanged(others...)
}

// ---------------------------------------------------------------------------
// TC-129: TC-I-008 → TC-02 (US-1 AS 1, 4, 5)
// ---------------------------------------------------------------------------

func TestReapIntegration_TCI008_ExpiredLeaseReclaimed(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	listen := listenEligible(ctx, t, urls)

	// 1–2: Worker A claims, then its Lease lapses (no notification).
	a := claimForCommit(ctx, t, sqlDB, wf, eligibleSeedAt(0))
	expireLease(ctx, t, sqlDB, a.taskID)
	before := readTask(ctx, t, sqlDB, a.taskID)
	requireNotifications(ctx, t, listen, sqlDB)

	// 3–5: one pass reaps it, changing only state, lease_token and worker_id, and notifies once.
	d := newReapPassDaemon(t, urls)
	if reaped, err := d.runReapPass(ctx); err != nil || reaped != 1 {
		t.Fatalf("runReapPass = (%d, %v), want (1, nil)", reaped, err)
	}
	after := readTask(ctx, t, sqlDB, a.taskID)
	if after.state != "Eligible" || after.leaseToken.Valid || after.workerID.Valid {
		t.Fatalf("reaped row %+v, want Eligible with NULL lease_token and worker_id", after)
	}
	expected := before
	expected.state, expected.leaseToken, expected.workerID = after.state, after.leaseToken, after.workerID
	if after != expected {
		t.Fatalf("reap changed another column:\n before %+v\n after  %+v", before, after)
	}
	requireNotifications(ctx, t, listen, sqlDB, a.taskID)

	// 6: Worker A's stale commit is rejected; nothing changes and nothing is notified.
	outcome, err := commitSuccess(ctx, sqlDB, a, before.attemptCount, `{}`)
	requireCommit(t, outcome, err, commitRejected)
	if row := readTask(ctx, t, sqlDB, a.taskID); row != after {
		t.Fatalf("stale commit changed the row:\n before %+v\n after  %+v", after, row)
	}
	requireNotifications(ctx, t, listen, sqlDB)

	// 7: Worker B claims the same Task with a new Lease.
	const identityB = "reaper-test-worker-b"
	b, ok, err := claimTask(ctx, sqlDB, identityB, 30)
	if err != nil || !ok || b.id != a.taskID {
		t.Fatalf("claimTask(B) = (%q, %v, %v), want Task %q", b.id, ok, err, a.taskID)
	}
	if b.leaseToken == a.token {
		t.Error("Worker B's Lease token equals Worker A's")
	}
	row := readTask(ctx, t, sqlDB, a.taskID)
	if row.state != "Claimed" || row.workerID.String != identityB || row.attemptCount != before.attemptCount+1 {
		t.Fatalf("row after B's claim %+v, want Claimed by %s at attempt %d", row, identityB, before.attemptCount+1)
	}
}

// ---------------------------------------------------------------------------
// TC-128: US-2 AS 1–5
// ---------------------------------------------------------------------------

func TestReapIntegration_StepLimitAndOrder(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	ids := seedExpiredClaimed(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), reapStepLimit+1)
	reaped, err := reapExpiredLeases(ctx, sqlDB)
	if err != nil || reaped != reapStepLimit {
		t.Fatalf("reapExpiredLeases = (%d, %v), want (1000, nil)", reaped, err)
	}
	latest := ids[len(ids)-1]
	if row := readTask(ctx, t, sqlDB, latest); row.state != "Claimed" {
		t.Fatalf("latest-expiry Task %s = %+v, want still Claimed", latest, row)
	}
	var claimed int
	if err := sqlDB.QueryRowContext(ctx, "SELECT count(*) FROM tasks WHERE state = 'Claimed'").Scan(&claimed); err != nil || claimed != 1 {
		t.Fatalf("Claimed Tasks = %d (%v), want 1", claimed, err)
	}
	requireReapNotified(ctx, t, listen, sqlDB, ids[:reapStepLimit])
}

func TestReapIntegration_PassDrainsBacklog(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	ids := seedExpiredClaimed(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), 2500)
	d := newReapPassDaemon(t, urls)
	var counts []int64
	d.reapExpired = func(ctx context.Context) (int64, error) {
		n, err := d.reapOnMainPool(ctx)
		counts = append(counts, n)
		return n, err
	}
	reaped, err := d.runReapPass(ctx)
	if err != nil || reaped != 2500 {
		t.Fatalf("runReapPass = (%d, %v), want (2500, nil)", reaped, err)
	}
	if !slices.Equal(counts, []int64{1000, 1000, 500}) {
		t.Fatalf("step counts = %v, want [1000 1000 500]", counts)
	}
	requireReapNotified(ctx, t, listen, sqlDB, ids)
	requireReaped(ctx, t, sqlDB, ids...)
}

func TestReapIntegration_SkipsLockedRow(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	ids := seedExpiredClaimed(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), 2)
	a, b := ids[0], ids[1]

	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin lock transaction: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, lockErr := tx.ExecContext(ctx, "SELECT id FROM tasks WHERE id = $1 FOR UPDATE", a); lockErr != nil {
		t.Fatalf("lock Task A: %v", lockErr)
	}
	stepCtx, cancel := context.WithTimeout(ctx, reapStepBound)
	reaped, err := reapExpiredLeases(stepCtx, sqlDB)
	cancel()
	if err != nil || reaped != 1 {
		t.Fatalf("reapExpiredLeases with A locked = (%d, %v), want (1, nil) without waiting", reaped, err)
	}
	requireReaped(ctx, t, sqlDB, b)
	requireReapNotified(ctx, t, listen, sqlDB, []string{b})
	if err := tx.Rollback(); err != nil {
		t.Fatalf("roll back lock transaction: %v", err)
	}

	if reaped, err := newReapPassDaemon(t, urls).runReapPass(ctx); err != nil || reaped != 1 {
		t.Fatalf("runReapPass after release = (%d, %v), want (1, nil)", reaped, err)
	}
	requireReaped(ctx, t, sqlDB, a)
	requireReapNotified(ctx, t, listen, sqlDB, []string{a})
}

func TestReapIntegration_StepNotifiesOnlyOnCommit(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(map[bool]string{true: "commit", false: "rollback"}[commit], func(t *testing.T) {
			urls, sqlDB := newClaimTestDatabase(t)
			ctx := t.Context()
			listen := listenEligible(ctx, t, urls)
			ids := seedExpiredClaimed(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), 3)
			before := make(map[string]taskRow, len(ids))
			for _, id := range ids {
				before[id] = readTask(ctx, t, sqlDB, id)
			}

			tx, err := sqlDB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin step transaction: %v", err)
			}
			t.Cleanup(func() { _ = tx.Rollback() })
			if reaped, err := reapExpiredLeases(ctx, tx); err != nil || reaped != int64(len(ids)) {
				t.Fatalf("reapExpiredLeases in tx = (%d, %v), want (%d, nil)", reaped, err, len(ids))
			}
			requireReapNotified(ctx, t, listen, sqlDB, nil) // nothing before the transaction ends

			if commit {
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit step transaction: %v", err)
				}
				requireReapNotified(ctx, t, listen, sqlDB, ids)
				requireReaped(ctx, t, sqlDB, ids...)
				return
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("roll back step transaction: %v", err)
			}
			requireReapNotified(ctx, t, listen, sqlDB, nil)
			for _, id := range ids {
				if row := readTask(ctx, t, sqlDB, id); row != before[id] || row.state != "Claimed" {
					t.Fatalf("Task %s after rollback %+v, want unchanged %+v", id, row, before[id])
				}
			}
		})
	}
}

func TestReapIntegration_ConcurrentPassesReapOnce(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	ids := seedExpiredClaimed(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), 2000)
	daemons := []*Daemon{newReapPassDaemon(t, urls), newReapPassDaemon(t, urls)}

	start := make(chan struct{})
	var wg sync.WaitGroup
	reaped := make([]int64, len(daemons))
	errs := make([]error, len(daemons))
	for i, d := range daemons {
		wg.Go(func() {
			<-start
			reaped[i], errs[i] = d.runReapPass(ctx)
		})
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("pass %d: %v", i, err)
		}
	}
	if total := reaped[0] + reaped[1]; total != 2000 {
		t.Fatalf("reaped %d + %d = %d, want 2000", reaped[0], reaped[1], total)
	}
	requireReapNotified(ctx, t, listen, sqlDB, ids)
	requireReaped(ctx, t, sqlDB, ids...)
}

// ---------------------------------------------------------------------------
// TC-130: a production Daemon reclaims an expired Lease end to end (US-1 AS 6, US-3 AS 1, SC-001).
// ---------------------------------------------------------------------------

func TestActiveReaperIntegration_DaemonReclaimsExpiredLease(t *testing.T) {
	const trials = 20
	f := newClaimDaemonIntegration(t) // sweep ticker never fired; reaper at 1 s on production seams
	f.d.newHeartbeatTicker = newFakeRetryTimers().factory
	f.d.webhooks.newRetryTimer = (&immediateTimers{}).factory
	srvURL := startReceiver(t, newRecordingReceiver(statusSequence(http.StatusOK)))
	payload := `{"url":"` + srvURL + `/hook","method":"POST","body":{"s20":true}}`
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, f.sqlDB)
	listen := listenEligibleAndBarrier(ctx, t, f.urls)
	countEntries := func(pred func(recordedEntry) bool) int {
		n := 0
		for _, e := range f.logs.snapshot() {
			if pred(e) {
				n++
			}
		}
		return n
	}
	awaitEntry := func(d time.Duration, what string, pred func(recordedEntry) bool) {
		t.Helper()
		waitWithin(t, f.logs.changed, d, what, func() bool { return countEntries(pred) >= 1 })
	}

	f.start(t)
	f.logs.waitForMessage(t, "worker listener established")
	awaitEntry(readinessBound, "establishment wake claim attempt", wakeNoneAttempt)

	for trial := 1; trial <= trials; trial++ {
		// 1–2: an Eligible Task, claimed as another Worker (neither step notifies).
		id := seedTask(ctx, t, f.sqlDB, wf, taskSeed{state: "Eligible", payload: payload, createdAgo: time.Minute})
		claimed, ok, err := claimTask(ctx, f.sqlDB, "reaper-test-worker-a", 30)
		if err != nil || !ok || claimed.id != id {
			t.Fatalf("trial %d: claimTask(A) = (%q, %v, %v), want %q", trial, claimed.id, ok, err, id)
		}
		// 3: the Lease lapses on the Datastore clock.
		var moved string
		if err := f.sqlDB.QueryRowContext(ctx,
			"UPDATE tasks SET expires_at = NOW() - INTERVAL '1 second' WHERE id = $1 RETURNING NOW()::text", id).Scan(&moved); err != nil {
			t.Fatalf("trial %d: expire Lease: %v", trial, err)
		}
		// 4–6: only the reaper can notify it; the Daemon wakes, claims and commits it.
		awaitNotification(ctx, t, listen, id)
		awaitEntry(readinessBound, "wake claim of the reaped Task", wakeClaimOf(id))
		awaitEntry(readinessBound, "success commit of the reaped Task", committedAs(id, "Succeeded"))

		// 7: read once, after the commit, and assert commit-preserved fields only.
		row := readTask(ctx, t, f.sqlDB, id)
		if row.state != "Succeeded" || row.workerID.String != f.d.workerIdentity || row.attemptCount != 2 {
			t.Fatalf("trial %d: row %+v, want Succeeded by %s at attempt 2", trial, row, f.d.workerIdentity)
		}
		var latency float64
		if err := f.sqlDB.QueryRowContext(ctx, `SELECT extract(epoch FROM
			(expires_at - make_interval(secs => $2)) - $3::timestamptz)::float8 FROM tasks WHERE id = $1`,
			id, f.d.cfg.LeaseTTLSeconds, moved).Scan(&latency); err != nil {
			t.Fatalf("trial %d: read latency: %v", trial, err)
		}
		if latency > 2 {
			t.Fatalf("trial %d: claimed %.3fs after the Lease expired, want ≤ 2s", trial, latency)
		}
		// 8: quiesce: no further notification for this Task.
		if got := eligibleUntilBarrier(ctx, t, listen, f.sqlDB); slices.Contains(got, id) {
			t.Fatalf("trial %d: Task %s notified again: %q", trial, id, got)
		}
	}
}
