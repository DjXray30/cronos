//go:build integration

package worker

import (
	"context"
	"database/sql"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"cronos/internal/uuid"
)

// ---------------------------------------------------------------------------
// BackoffScheduler integration tests (019 research R-11).
// TC-121: the Backoff Scan against a real Datastore, with notifications proven present or absent
// by S-18's sentinel. TC-122: TC-I-007 → TC-18 end to end through a production Worker Daemon.
// ---------------------------------------------------------------------------

// requireNotifiedSet fails unless exactly want arrived on listen before a sentinel, in any order
// and with no id repeated.
func requireNotifiedSet(ctx context.Context, t *testing.T, listen *pgx.Conn, sqlDB *sql.DB, want ...string) {
	t.Helper()
	got := eligibleNotificationsUntilSentinel(ctx, t, listen, sqlDB)
	sortedGot, sortedWant := slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want))
	if !slices.Equal(sortedGot, sortedWant) {
		t.Fatalf("task_eligible notifications %q, want each of %q exactly once", got, want)
	}
}

// snapshotTasks reads every id now and returns a check that requires each row to be unchanged.
func snapshotTasks(ctx context.Context, t *testing.T, sqlDB *sql.DB, ids ...string) (requireUnchanged func()) {
	t.Helper()
	before := make(map[string]taskRow, len(ids))
	for _, id := range ids {
		before[id] = readTask(ctx, t, sqlDB, id)
	}
	return func() {
		t.Helper()
		for _, id := range ids {
			if after := readTask(ctx, t, sqlDB, id); after != before[id] {
				t.Errorf("task %s changed by the scan:\n before %+v\n after  %+v", id, before[id], after)
			}
		}
	}
}

// requireScan runs one scan on ds and requires it to report want notified.
func requireScan(ctx context.Context, t *testing.T, ds backoffScanDatastore, want int64) {
	t.Helper()
	scanCtx, cancel := context.WithTimeout(ctx, backoffScanBound)
	defer cancel()
	notified, err := scanBackoffResumption(scanCtx, ds)
	if err != nil || notified != want {
		t.Fatalf("scanBackoffResumption = (%d, %v), want (%d, nil)", notified, err, want)
	}
}

func dueSeed() taskSeed {
	return taskSeed{state: "Eligible", nextEligibleOffset: offset(-time.Second)}
}

func TestBackoffScanIntegration_DueTaskNotified(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	id := seedTask(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), dueSeed())
	unchanged := snapshotTasks(ctx, t, sqlDB, id)

	requireScan(ctx, t, sqlDB, 1)
	requireNotifiedSet(ctx, t, listen, sqlDB, id)
	unchanged()
}

func TestBackoffScanIntegration_NotYetDueThenDue(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	id := seedTask(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), taskSeed{state: "Eligible", nextEligibleOffset: offset(time.Hour)})
	unchanged := snapshotTasks(ctx, t, sqlDB, id)

	requireScan(ctx, t, sqlDB, 0)
	requireNotifiedSet(ctx, t, listen, sqlDB)
	unchanged()

	if _, err := sqlDB.ExecContext(ctx,
		"UPDATE tasks SET next_eligible_at = NOW() - interval '1 second' WHERE id = $1", id); err != nil {
		t.Fatalf("make task due: %v", err)
	}
	unchanged = snapshotTasks(ctx, t, sqlDB, id)
	requireScan(ctx, t, sqlDB, 1)
	requireNotifiedSet(ctx, t, listen, sqlDB, id)
	unchanged()
}

func TestBackoffScanIntegration_UnsetNotNotified(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	id := seedTask(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), taskSeed{state: "Eligible"})
	unchanged := snapshotTasks(ctx, t, sqlDB, id)

	requireScan(ctx, t, sqlDB, 0)
	requireNotifiedSet(ctx, t, listen, sqlDB)
	unchanged()
}

func TestBackoffScanIntegration_NonEligibleNotNotified(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	wf := seedWorkflow(ctx, t, sqlDB)
	ids := make([]string, 0, 4)
	for _, state := range []string{"Pending", "Claimed", "Succeeded", "Failed"} {
		ids = append(ids, seedTask(ctx, t, sqlDB, wf, taskSeed{state: state, nextEligibleOffset: offset(-time.Second)}))
	}
	unchanged := snapshotTasks(ctx, t, sqlDB, ids...)

	requireScan(ctx, t, sqlDB, 0)
	requireNotifiedSet(ctx, t, listen, sqlDB)
	unchanged()
}

func TestBackoffScanIntegration_MultipleDueEachOnce(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	wf := seedWorkflow(ctx, t, sqlDB)
	due := []string{
		seedTask(ctx, t, sqlDB, wf, dueSeed()),
		seedTask(ctx, t, sqlDB, wf, dueSeed()),
		seedTask(ctx, t, sqlDB, wf, dueSeed()),
	}
	later := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Eligible", nextEligibleOffset: offset(time.Hour)})
	unchanged := snapshotTasks(ctx, t, sqlDB, append(slices.Clone(due), later)...)

	requireScan(ctx, t, sqlDB, 3)
	requireNotifiedSet(ctx, t, listen, sqlDB, due...)
	unchanged()
}

// lockTask begins a transaction on its own connection and locks id's row in it.
func lockTask(ctx context.Context, t *testing.T, sqlDB *sql.DB, id string) *sql.Tx {
	t.Helper()
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin locking transaction: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var locked string
	if err := tx.QueryRowContext(ctx, "SELECT id::text FROM tasks WHERE id = $1 FOR UPDATE", id).Scan(&locked); err != nil {
		t.Fatalf("lock task %s: %v", id, err)
	}
	return tx
}

func TestBackoffScanIntegration_SkipsRowLockedElsewhere(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	listen := listenEligible(ctx, t, urls)
	wf := seedWorkflow(ctx, t, sqlDB)
	a, b := seedTask(ctx, t, sqlDB, wf, dueSeed()), seedTask(ctx, t, sqlDB, wf, dueSeed())
	unchanged := snapshotTasks(ctx, t, sqlDB, a, b)

	tx := lockTask(ctx, t, sqlDB, a)
	requireScan(ctx, t, sqlDB, 1)
	requireNotifiedSet(ctx, t, listen, sqlDB, b)
	if err := tx.Rollback(); err != nil {
		t.Fatalf("roll back locking transaction: %v", err)
	}

	// B stays due, so lock it now: the next scan must then notify exactly A.
	lockTask(ctx, t, sqlDB, b)
	requireScan(ctx, t, sqlDB, 1)
	requireNotifiedSet(ctx, t, listen, sqlDB, a)
	unchanged()
}

func TestBackoffScanIntegration_NotifiesOnCommitOnly(t *testing.T) {
	for _, commit := range []bool{true, false} {
		name := map[bool]string{true: "commit", false: "rollback"}[commit]
		t.Run(name, func(t *testing.T) {
			urls, sqlDB := newClaimTestDatabase(t)
			ctx := t.Context()
			listen := listenEligible(ctx, t, urls)
			a := seedTask(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), dueSeed())
			unchanged := snapshotTasks(ctx, t, sqlDB, a)

			tx, err := sqlDB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin scan transaction: %v", err)
			}
			t.Cleanup(func() { _ = tx.Rollback() })
			requireScan(ctx, t, tx, 1)
			requireScan(ctx, t, sqlDB, 0) // A is locked by tx: skipped, not waited on
			requireNotifiedSet(ctx, t, listen, sqlDB)

			if commit {
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit scan transaction: %v", err)
				}
				requireNotifiedSet(ctx, t, listen, sqlDB, a)
			} else {
				if err := tx.Rollback(); err != nil {
					t.Fatalf("roll back scan transaction: %v", err)
				}
				requireNotifiedSet(ctx, t, listen, sqlDB)
			}
			unchanged()
		})
	}
}

// ---------------------------------------------------------------------------
// TC-122: TC-I-007 → TC-18 through a production Worker Daemon.
// ---------------------------------------------------------------------------

// backoffTestBarrierChannel is a test-only channel the Daemon never listens on, so a barrier sent
// on it never wakes the Daemon ([ASSUMPTION] TEST_BARRIER_CHANNEL).
const backoffTestBarrierChannel = "backoff_test_barrier"

// listenEligibleAndBarrier opens a test connection that listens on task_eligible and the barrier
// channel; it is closed in cleanup.
func listenEligibleAndBarrier(ctx context.Context, t *testing.T, urls listenerTestURLs) *pgx.Conn {
	t.Helper()
	conn := listenEligible(ctx, t, urls)
	if _, err := conn.Exec(ctx, "LISTEN "+backoffTestBarrierChannel); err != nil {
		t.Fatalf("LISTEN %s: %v", backoffTestBarrierChannel, err)
	}
	return conn
}

// eligibleUntilBarrier sends a fresh barrier on the test-only channel and returns the
// task_eligible payloads listen received before it.
func eligibleUntilBarrier(ctx context.Context, t *testing.T, listen *pgx.Conn, sqlDB *sql.DB) []string {
	t.Helper()
	barrier := "barrier-" + uuid.NewV4()
	if _, err := sqlDB.ExecContext(ctx, "SELECT pg_notify('"+backoffTestBarrierChannel+"', $1)", barrier); err != nil {
		t.Fatalf("send barrier: %v", err)
	}
	guardCtx, cancel := context.WithTimeout(ctx, notificationGuard)
	defer cancel()
	var payloads []string
	for {
		n, err := listen.WaitForNotification(guardCtx)
		if err != nil {
			t.Fatalf("wait for barrier: %v", err)
		}
		switch {
		case n.Channel == backoffTestBarrierChannel && n.Payload == barrier:
			return payloads
		case n.Channel == "task_eligible":
			payloads = append(payloads, n.Payload)
		}
	}
}

// awaitNotification waits, bounded by notificationGuard, for a task_eligible payload equal to id.
func awaitNotification(ctx context.Context, t *testing.T, listen *pgx.Conn, id string) {
	t.Helper()
	guardCtx, cancel := context.WithTimeout(ctx, notificationGuard)
	defer cancel()
	for {
		n, err := listen.WaitForNotification(guardCtx)
		if err != nil {
			t.Fatalf("wait for task_eligible %s: %v", id, err)
		}
		if n.Channel == "task_eligible" && n.Payload == id {
			return
		}
	}
}

// backoffDaemonIntegration is a production Daemon whose fallback sweep never fires, whose Lease is
// never renewed, whose webhook retries wait for nothing and whose receiver answers 500 on every
// try. The BackoffScheduler keeps its production ticker, scan and bound.
type backoffDaemonIntegration struct {
	*claimDaemonIntegration
	listen  *pgx.Conn
	payload string
	wf      string
}

func newBackoffDaemonIntegration(t *testing.T) *backoffDaemonIntegration {
	t.Helper()
	f := &backoffDaemonIntegration{claimDaemonIntegration: newClaimDaemonIntegration(t)}
	f.d.newHeartbeatTicker = newFakeRetryTimers().factory
	f.d.webhooks.newRetryTimer = (&immediateTimers{}).factory
	srvURL := startReceiver(t, newRecordingReceiver(statusSequence(http.StatusInternalServerError)))
	f.payload = `{"url":"` + srvURL + `/hook","method":"POST","body":{"s19":true}}`
	ctx := t.Context()
	f.wf = seedWorkflow(ctx, t, f.sqlDB)
	f.listen = listenEligibleAndBarrier(ctx, t, f.urls)
	return f
}

// countEntries returns how many recorded entries satisfy pred.
func (f *backoffDaemonIntegration) countEntries(pred func(recordedEntry) bool) int {
	n := 0
	for _, e := range f.logs.snapshot() {
		if pred(e) {
			n++
		}
	}
	return n
}

// awaitEntries waits, bounded by d, until at least n entries satisfy pred.
func (f *backoffDaemonIntegration) awaitEntries(t *testing.T, d time.Duration, what string, n int, pred func(recordedEntry) bool) {
	t.Helper()
	waitWithin(t, f.logs.changed, d, what, func() bool { return f.countEntries(pred) >= n })
}

func wakeNoneAttempt(e recordedEntry) bool {
	return e.msg == msgClaimAttempt && e.attrs["source"] == any(string(triggerWake)) &&
		e.attrs["outcome"] == any(string(claimOutcomeNone))
}

func wakeClaimOf(id string) func(recordedEntry) bool {
	return func(e recordedEntry) bool {
		return e.msg == msgClaimAttempt && e.attrs["source"] == any(string(triggerWake)) &&
			e.attrs["outcome"] == any(string(claimOutcomeClaimed)) && e.attrs["task_id"] == any(id)
	}
}

func committedAs(id, state string) func(recordedEntry) bool {
	return func(e recordedEntry) bool {
		return e.msg == msgTaskCommit && e.attrs["task_id"] == any(id) &&
			e.attrs["outcome"] == any(string(commitCommitted)) && e.attrs["state"] == any(state)
	}
}

// startReady starts the Daemon and waits for its listener and the establishment wake's claim
// attempt before anything is seeded (plan Risk R-d).
func (f *backoffDaemonIntegration) startReady(t *testing.T) {
	t.Helper()
	f.start(t)
	f.logs.waitForMessage(t, "worker listener established")
	f.awaitEntries(t, readinessBound, "establishment wake claim attempt", 1, wakeNoneAttempt)
}

// requireBackoffFromNow requires id's next_eligible_at to be within 5 s of the Datastore's NOW()
// plus minutes.
func (f *backoffDaemonIntegration) requireBackoffFromNow(ctx context.Context, t *testing.T, id string, minutes int) {
	t.Helper()
	var drift float64
	if err := f.sqlDB.QueryRowContext(ctx, `SELECT abs(extract(epoch FROM
		next_eligible_at - (NOW() + make_interval(mins => $2))))::float8 FROM tasks WHERE id = $1`, id, minutes).Scan(&drift); err != nil {
		t.Fatalf("read backoff of %s: %v", id, err)
	}
	if drift > 5 {
		t.Fatalf("next_eligible_at of %s is %.1fs from NOW() + %d min, want ≤ 5s (datastore now %s)",
			id, drift, minutes, datastoreNow(ctx, t, f.sqlDB))
	}
}

// makeDue sets id's next_eligible_at to the Datastore's NOW(), sending no notification, and returns
// that due time as text.
func (f *backoffDaemonIntegration) makeDue(ctx context.Context, t *testing.T, id string) string {
	t.Helper()
	var due string
	if err := f.sqlDB.QueryRowContext(ctx,
		"UPDATE tasks SET next_eligible_at = NOW() WHERE id = $1 RETURNING next_eligible_at::text", id).Scan(&due); err != nil {
		t.Fatalf("make %s due: %v", id, err)
	}
	return due
}

// claimLatency returns the seconds from due to the claim of id, on the Datastore clock: the claim
// time is expires_at − LEASE_TTL_SECONDS (the retry commit leaves expires_at as the claim set it).
func (f *backoffDaemonIntegration) claimLatency(ctx context.Context, t *testing.T, id, due string) float64 {
	t.Helper()
	var latency float64
	if err := f.sqlDB.QueryRowContext(ctx, `SELECT extract(epoch FROM
		(expires_at - make_interval(secs => $2)) - $3::timestamptz)::float8 FROM tasks WHERE id = $1`,
		id, f.d.cfg.LeaseTTLSeconds, due).Scan(&latency); err != nil {
		t.Fatalf("read claim latency of %s: %v", id, err)
	}
	return latency
}

func TestBackoffSchedulerIntegration_TCI007_BackoffResumes(t *testing.T) {
	f := newBackoffDaemonIntegration(t)
	ctx := t.Context()
	f.startReady(t)

	// Attempt 1 fails: Eligible again with a 2-minute backoff.
	id := seedTask(ctx, t, f.sqlDB, f.wf, taskSeed{state: "Eligible", payload: f.payload})
	if _, err := f.sqlDB.ExecContext(ctx, "SELECT pg_notify('task_eligible', $1)", id); err != nil {
		t.Fatalf("wake the Daemon: %v", err)
	}
	f.awaitEntries(t, readinessBound, "attempt 1 retry commit", 1, committedAs(id, "Eligible"))
	f.requireBackoffFromNow(ctx, t, id, 2)

	// Quiesce: the retry's own notification finds nothing due.
	f.awaitEntries(t, readinessBound, "claim attempt for the retry notification", 2, wakeNoneAttempt)
	eligibleUntilBarrier(ctx, t, f.listen, f.sqlDB)

	// The backoff elapses: only the scheduler can notify the Task.
	due := f.makeDue(ctx, t, id)
	awaitNotification(ctx, t, f.listen, id)
	f.awaitEntries(t, claimBound, "wake claim at attempt 2", 2, wakeClaimOf(id))
	if latency := f.claimLatency(ctx, t, id, due); latency > 2 {
		t.Errorf("claimed %.3fs after falling due, want ≤ 2s", latency)
	}

	// Attempt 2 fails: the backoff doubles to 4 minutes.
	f.awaitEntries(t, readinessBound, "attempt 2 retry commit", 2, committedAs(id, "Eligible"))
	if row := readTask(ctx, t, f.sqlDB, id); row.attemptCount != 2 || row.state != "Eligible" {
		t.Fatalf("row %+v, want Eligible at attempt 2", row)
	}
	f.requireBackoffFromNow(ctx, t, id, 4)
}

func TestBackoffSchedulerIntegration_TCI007_LatencyTrials(t *testing.T) {
	const trials = 20
	f := newBackoffDaemonIntegration(t)
	ctx := t.Context()
	f.startReady(t)
	for trial := 1; trial <= trials; trial++ {
		noneBefore := f.countEntries(wakeNoneAttempt)
		id := seedTask(ctx, t, f.sqlDB, f.wf, taskSeed{
			state: "Eligible", payload: f.payload, attemptCount: 1, nextEligibleOffset: offset(time.Hour),
		})
		due := f.makeDue(ctx, t, id)
		awaitNotification(ctx, t, f.listen, id)
		f.awaitEntries(t, claimBound, "trial wake claim", 1, wakeClaimOf(id))
		if latency := f.claimLatency(ctx, t, id, due); latency > 2 {
			t.Fatalf("trial %d: claimed %.3fs after falling due, want ≤ 2s", trial, latency)
		}
		f.awaitEntries(t, readinessBound, "trial retry commit", 1, committedAs(id, "Eligible"))
		if row := readTask(ctx, t, f.sqlDB, id); row.attemptCount != 2 {
			t.Fatalf("trial %d: attempt_count = %d, want 2", trial, row.attemptCount)
		}
		f.awaitEntries(t, readinessBound, "trial quiesce claim attempt", noneBefore+1, wakeNoneAttempt)
		eligibleUntilBarrier(ctx, t, f.listen, f.sqlDB)
	}
}

// scanCompletions wraps the production scan, numbering each start and recording completed scans
// by start number without ever blocking the scheduler (SCAN_COMPLETION_SIGNAL).
type scanCompletions struct {
	starts  atomic.Int64
	changed *broadcast

	mu        sync.Mutex
	completed []int64
}

func (s *scanCompletions) wrap(scan func(context.Context) (int64, error)) func(context.Context) (int64, error) {
	return func(ctx context.Context) (int64, error) {
		n := s.starts.Add(1)
		notified, err := scan(ctx)
		s.mu.Lock()
		s.completed = append(s.completed, n)
		s.mu.Unlock()
		s.changed.notify()
		return notified, err
	}
}

func (s *scanCompletions) completedAfter(s0 int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.completed {
		if c > s0 {
			n++
		}
	}
	return n
}

func TestBackoffSchedulerIntegration_TCI007_PoisonTaskNeverNotified(t *testing.T) {
	f := newBackoffDaemonIntegration(t)
	ctx := t.Context()
	scans := &scanCompletions{changed: newBroadcast()}
	f.d.scanBackoff = scans.wrap(f.d.scanBackoffOnMainPool)
	f.startReady(t)

	// Attempt 3 = MAX_TASK_ATTEMPTS: the scheduler wakes the Daemon, the claim makes the last
	// attempt and its failure is terminal.
	id := seedTask(ctx, t, f.sqlDB, f.wf, taskSeed{
		state: "Eligible", payload: f.payload, attemptCount: 2, nextEligibleOffset: offset(-time.Second),
	})
	f.awaitEntries(t, readinessBound, "terminal commit", 1, committedAs(id, "Failed"))
	eligibleUntilBarrier(ctx, t, f.listen, f.sqlDB)

	s0 := scans.starts.Load()
	waitWithin(t, scans.changed, readinessBound, "3 completed scans", func() bool { return scans.completedAfter(s0) >= 3 })
	if got := eligibleUntilBarrier(ctx, t, f.listen, f.sqlDB); slices.Contains(got, id) {
		t.Errorf("poison Task %s notified after its terminal commit: %q", id, got)
	}
	if row := readTask(ctx, t, f.sqlDB, id); row.state != "Failed" || row.attemptCount != 3 {
		t.Errorf("row %+v, want Failed at attempt 3", row)
	}
}
