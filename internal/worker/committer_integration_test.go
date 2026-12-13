//go:build integration

package worker

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"cronos/internal/config"
	"cronos/internal/db"
	"cronos/internal/task"
	"cronos/internal/uuid"
	"cronos/internal/workflow"
)

// ---------------------------------------------------------------------------
// Commit integration harness (018 research R-09): per-test migrated databases from the S-15
// helper, Tasks claimed by claimTask, and notifications observed on a dedicated LISTEN connection
// whose absence or count is proven by a sentinel notification, never by waiting.
// TC-113: the success commit. TC-114: the retry and terminal commits, the largest backoff and
// Heartbeat pool isolation. TC-115: the running Worker commits.
// ---------------------------------------------------------------------------

// notificationGuard bounds waiting for the sentinel. It is a failure guard only.
const notificationGuard = 10 * time.Second

// listenEligible opens a connection on urls.notify that has run LISTEN task_eligible; it is closed
// in cleanup.
func listenEligible(ctx context.Context, t *testing.T, urls listenerTestURLs) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, urls.notify)
	if err != nil {
		t.Fatalf("listen connection: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(context.WithoutCancel(ctx)); err != nil {
			t.Errorf("close listen connection: %v", err)
		}
	})
	if _, err := conn.Exec(ctx, "LISTEN task_eligible"); err != nil {
		t.Fatalf("LISTEN task_eligible: %v", err)
	}
	return conn
}

// eligibleNotificationsUntilSentinel sends a fresh sentinel on task_eligible from sqlDB and
// returns the payloads listen received before it. PostgreSQL delivers one session's notifications
// in commit order, so everything committed before the sentinel arrives first.
func eligibleNotificationsUntilSentinel(ctx context.Context, t *testing.T, listen *pgx.Conn, sqlDB *sql.DB) []string {
	t.Helper()
	sentinel := "sentinel-" + uuid.NewV4()
	if _, err := sqlDB.ExecContext(ctx, "SELECT pg_notify('task_eligible', $1)", sentinel); err != nil {
		t.Fatalf("send sentinel: %v", err)
	}
	guardCtx, cancel := context.WithTimeout(ctx, notificationGuard)
	defer cancel()
	var payloads []string
	for {
		n, err := listen.WaitForNotification(guardCtx)
		if err != nil {
			t.Fatalf("wait for sentinel notification: %v", err)
		}
		if n.Payload == sentinel {
			return payloads
		}
		payloads = append(payloads, n.Payload)
	}
}

// requireNotifications fails unless exactly want arrived on listen before a sentinel.
func requireNotifications(ctx context.Context, t *testing.T, listen *pgx.Conn, sqlDB *sql.DB, want ...string) {
	t.Helper()
	got := eligibleNotificationsUntilSentinel(ctx, t, listen, sqlDB)
	if len(got) != len(want) {
		t.Fatalf("task_eligible notifications %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("task_eligible notifications %q, want %q", got, want)
		}
	}
}

// claimForCommit seeds a Task and claims it with claimTask (TTL 30) under a fresh Worker identity,
// requiring the claim to take the seeded Task, and returns the resulting Lease.
func claimForCommit(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string, seed taskSeed) lease {
	t.Helper()
	id := seedTask(ctx, t, sqlDB, wf, seed)
	identity := testIdentity()
	claimed, ok, err := claimTask(ctx, sqlDB, identity, 30)
	if err != nil || !ok || claimed.id != id {
		t.Fatalf("claimTask() = (%q, %v, %v), want the seeded Task %q", claimed.id, ok, err, id)
	}
	return lease{taskID: claimed.id, token: claimed.leaseToken, workerIdentity: identity}
}

// datastoreNow reads the Datastore's NOW() as text.
func datastoreNow(ctx context.Context, t *testing.T, sqlDB *sql.DB) string {
	t.Helper()
	var now string
	if err := sqlDB.QueryRowContext(ctx, "SELECT NOW()::text").Scan(&now); err != nil {
		t.Fatalf("read NOW(): %v", err)
	}
	return now
}

// reclaimLikeReaper runs TDD §4's Active Reaper UPDATE restricted to id, requiring one row. It
// omits the reaper's pg_notify, so the only notifications a test sees are commits' and sentinels.
func reclaimLikeReaper(ctx context.Context, t *testing.T, sqlDB *sql.DB, id string) {
	t.Helper()
	result, err := sqlDB.ExecContext(ctx, `UPDATE tasks SET state = 'Eligible', lease_token = NULL, worker_id = NULL
		WHERE id = $1 AND state = 'Claimed' AND expires_at < NOW()`, id)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("reclaim matched %d rows (%v), want 1", n, err)
	}
}

// expireLease moves id's expiry one second into the Datastore's past.
func expireLease(ctx context.Context, t *testing.T, sqlDB *sql.DB, id string) {
	t.Helper()
	setLease(ctx, t, sqlDB, id, "expires_at = NOW() - INTERVAL '1 second'")
}

func requireCommit(t *testing.T, outcome commitOutcome, err error, want commitOutcome) {
	t.Helper()
	if outcome != want || err != nil {
		t.Fatalf("commit = (%q, %v), want (%q, nil)", outcome, err, want)
	}
}

func eligibleSeedAt(attemptCount int) taskSeed {
	return taskSeed{state: "Eligible", attemptCount: attemptCount, createdAgo: time.Hour}
}

// ---------------------------------------------------------------------------
// TC-113: Story 1
// ---------------------------------------------------------------------------

func TestCommitIntegration_SuccessRowAndResult(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	l := claimForCommit(ctx, t, sqlDB, wf, eligibleSeedAt(0))
	listen := listenEligible(ctx, t, urls)
	before := readTask(ctx, t, sqlDB, l.taskID)

	resultJSON, err := encodeResultPayload(executionResult{outcome: executionSucceeded, tries: 1, statusCode: 201, body: []byte(`{"id":42}`)})
	if err != nil {
		t.Fatalf("encodeResultPayload: %v", err)
	}
	outcome, err := commitSuccess(ctx, sqlDB, l, before.attemptCount, resultJSON)
	requireCommit(t, outcome, err, commitCommitted)

	after := readTask(ctx, t, sqlDB, l.taskID)
	const want = `{"status_code":201,"body":"{\"id\":42}","body_truncated":false}`
	if after.state != string(task.StateSucceeded) || after.leaseToken.Valid {
		t.Fatalf("row state %q, lease token %v; want Succeeded and NULL", after.state, after.leaseToken)
	}
	if !after.resultPayload.Valid || !jsonEqual(t, []byte(after.resultPayload.String), []byte(want)) {
		t.Fatalf("result_payload %v, want %s", after.resultPayload, want)
	}
	expected := before
	expected.state, expected.leaseToken, expected.resultPayload = after.state, after.leaseToken, after.resultPayload
	if after != expected {
		t.Fatalf("commit changed another column:\n before %+v\n after  %+v", before, after)
	}

	wfRead, err := workflow.Store{}.GetByID(ctx, sqlDB, wf)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if len(wfRead.Tasks) != 1 || wfRead.Tasks[0].State != task.StateSucceeded ||
		!jsonEqual(t, wfRead.Tasks[0].ResultPayload, []byte(want)) {
		t.Fatalf("S-11 read-back %+v, want the Task Succeeded with result %s", wfRead.Tasks, want)
	}
	requireNotifications(ctx, t, listen, sqlDB)
}

// commitSuccessResult claims a fresh Task, commits result through commitSuccess, requires the S-11
// status read (workflow.Store.GetByID) to return the Task Succeeded with the same result_payload
// (FR-020 bullet 2), and returns the stored result_payload text.
func commitSuccessResult(t *testing.T, result executionResult) string {
	t.Helper()
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	l := claimForCommit(ctx, t, sqlDB, wf, eligibleSeedAt(0))
	resultJSON, err := encodeResultPayload(result)
	if err != nil {
		t.Fatalf("encodeResultPayload: %v", err)
	}
	outcome, err := commitSuccess(ctx, sqlDB, l, 1, resultJSON)
	requireCommit(t, outcome, err, commitCommitted)
	row := readTask(ctx, t, sqlDB, l.taskID)
	if row.state != string(task.StateSucceeded) || !row.resultPayload.Valid {
		t.Fatalf("row %+v, want Succeeded with a result", row)
	}
	wfRead, err := workflow.Store{}.GetByID(ctx, sqlDB, wf)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if len(wfRead.Tasks) != 1 || wfRead.Tasks[0].State != task.StateSucceeded ||
		!jsonEqual(t, wfRead.Tasks[0].ResultPayload, []byte(row.resultPayload.String)) {
		t.Fatalf("S-11 read-back %+v, want the Task Succeeded with result %s", wfRead.Tasks, row.resultPayload.String)
	}
	return row.resultPayload.String
}

// TestCommitIntegration_SuccessNoOpResult: the no-op Success stores {}, and commitSuccessResult
// requires the S-11 read-back to return the Task Succeeded with that same {} (FR-020 bullet 2).
func TestCommitIntegration_SuccessNoOpResult(t *testing.T) {
	if got := commitSuccessResult(t, executionResult{outcome: executionSucceeded}); !jsonEqual(t, []byte(got), []byte(`{}`)) {
		t.Fatalf("result_payload %s, want {}", got)
	}
}

func TestCommitIntegration_SuccessTruncatedBody(t *testing.T) {
	body := strings.Repeat("b", 262_144)
	got := commitSuccessResult(t, executionResult{outcome: executionSucceeded, tries: 1, statusCode: 200, body: []byte(body), truncated: true})
	want := `{"status_code":200,"body":"` + body + `","body_truncated":true}`
	if !jsonEqual(t, []byte(got), []byte(want)) {
		t.Fatal("result_payload does not hold the full kept body with body_truncated true")
	}
}

func TestCommitIntegration_SuccessInvalidUTF8AndNUL(t *testing.T) {
	got := commitSuccessResult(t, executionResult{
		outcome: executionSucceeded, tries: 1, statusCode: 200,
		body: []byte("a\x00b\xC3\x28\xED\xA0\x80"),
	})
	want := `{"status_code":200,"body":"a�b�(���","body_truncated":false}`
	if !jsonEqual(t, []byte(got), []byte(want)) {
		t.Fatalf("result_payload %s, want %s", got, want)
	}
}

// ---------------------------------------------------------------------------
// TC-114: Story 3
// ---------------------------------------------------------------------------

// requireBackoffBetween fails unless id's next_eligible_at lies in [t0 + minutes, t1 + minutes]
// and within 5 s of NOW() + minutes, all compared in the Datastore.
func requireBackoffBetween(ctx context.Context, t *testing.T, sqlDB *sql.DB, id, t0, t1 string, minutes int64) {
	t.Helper()
	var inRange, near bool
	err := sqlDB.QueryRowContext(ctx, `
		SELECT next_eligible_at >= $2::timestamptz + $4::bigint * INTERVAL '1 minute'
		   AND next_eligible_at <= $3::timestamptz + $4::bigint * INTERVAL '1 minute',
		       abs(extract(epoch FROM next_eligible_at - (NOW() + $4::bigint * INTERVAL '1 minute'))) < 5
		FROM tasks WHERE id = $1`, id, t0, t1, minutes).Scan(&inRange, &near)
	if err != nil {
		t.Fatalf("read next_eligible_at: %v", err)
	}
	if !inRange || !near {
		t.Fatalf("next_eligible_at not the commit's NOW() + %d minutes (in range %v, within 5 s %v)", minutes, inRange, near)
	}
}

func TestCommitIntegration_RetryRowNotifiesAndBacksOff(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	for _, tc := range []struct {
		name    string
		seeded  int
		minutes int64
	}{{"attempt 1", 0, 2}, {"attempt 2", 1, 4}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			l := claimForCommit(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), eligibleSeedAt(tc.seeded))
			listen := listenEligible(ctx, t, urls)
			before := readTask(ctx, t, sqlDB, l.taskID)
			if before.attemptCount != tc.seeded+1 {
				t.Fatalf("claimed attempt_count %d, want %d", before.attemptCount, tc.seeded+1)
			}

			t0 := datastoreNow(ctx, t, sqlDB)
			outcome, err := commitRetry(ctx, sqlDB, l, before.attemptCount)
			t1 := datastoreNow(ctx, t, sqlDB)
			requireCommit(t, outcome, err, commitCommitted)

			after := readTask(ctx, t, sqlDB, l.taskID)
			if after.state != string(task.StateEligible) || after.leaseToken.Valid || after.workerID.Valid {
				t.Fatalf("row %+v, want Eligible with NULL lease_token and worker_id", after)
			}
			if after.attemptCount != before.attemptCount || after.resultPayload != before.resultPayload || after.expires != before.expires {
				t.Fatalf("commit changed attempt_count, result_payload or expires_at:\n before %+v\n after  %+v", before, after)
			}
			requireBackoffBetween(ctx, t, sqlDB, l.taskID, t0, t1, tc.minutes)
			requireNotifications(ctx, t, listen, sqlDB, l.taskID)
		})
	}
}

func TestCommitIntegration_RetryNotClaimableBeforeDue(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	l := claimForCommit(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), eligibleSeedAt(0))
	outcome, err := commitRetry(ctx, sqlDB, l, 1)
	requireCommit(t, outcome, err, commitCommitted)

	if early, claimed, claimErr := claimTask(ctx, sqlDB, testIdentity(), 30); claimErr != nil || claimed {
		t.Fatalf("claimTask() before due = (%q, %v, %v), want nothing claimed", early.id, claimed, claimErr)
	}
	setLease(ctx, t, sqlDB, l.taskID, "next_eligible_at = NOW() - INTERVAL '1 second'")
	got, claimed, err := claimTask(ctx, sqlDB, testIdentity(), 30)
	if err != nil || !claimed || got.id != l.taskID || got.attemptCount != 2 {
		t.Fatalf("claimTask() after due = (%q, attempt %d, %v, %v), want the Task at attempt 2", got.id, got.attemptCount, claimed, err)
	}
}

func TestCommitIntegration_RetryRejectedSendsNoNotification(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	l := claimForCommit(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), eligibleSeedAt(0))
	listen := listenEligible(ctx, t, urls)
	setLease(ctx, t, sqlDB, l.taskID, "expires_at = NOW() - INTERVAL '1 second'")
	before := readTask(ctx, t, sqlDB, l.taskID)

	outcome, err := commitRetry(ctx, sqlDB, l, 1)
	requireCommit(t, outcome, err, commitRejected)
	if after := readTask(ctx, t, sqlDB, l.taskID); after != before {
		t.Fatalf("rejected commit changed the row:\n before %+v\n after  %+v", before, after)
	}
	requireNotifications(ctx, t, listen, sqlDB)
}

func TestCommitIntegration_BackoffLargestExponent(t *testing.T) {
	_, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	l := claimForCommit(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), eligibleSeedAt(maxBackoffExponent-1))

	t0 := datastoreNow(ctx, t, sqlDB)
	outcome, err := commitRetry(ctx, sqlDB, l, maxBackoffExponent)
	t1 := datastoreNow(ctx, t, sqlDB)
	requireCommit(t, outcome, err, commitCommitted)

	var atLeast, atMost, future bool
	err = sqlDB.QueryRowContext(ctx, `
		SELECT next_eligible_at - $2::timestamptz >= INTERVAL '137438953472 minutes',
		       next_eligible_at - $3::timestamptz <= INTERVAL '137438953472 minutes',
		       next_eligible_at > NOW()
		FROM tasks WHERE id = $1`, l.taskID, t0, t1).Scan(&atLeast, &atMost, &future)
	if err != nil {
		t.Fatalf("read next_eligible_at: %v", err)
	}
	if !atLeast || !atMost || !future {
		t.Fatalf("next_eligible_at is not exactly the commit's NOW() + 2^37 minutes (≥t0 %v, ≤t1 %v, future %v)", atLeast, atMost, future)
	}
}

// ---------------------------------------------------------------------------
// TC-114: Story 4 and Heartbeat pool isolation
// ---------------------------------------------------------------------------

func readWorkflowStatus(ctx context.Context, t *testing.T, sqlDB *sql.DB, wf string) string {
	t.Helper()
	var status string
	if err := sqlDB.QueryRowContext(ctx, "SELECT status FROM workflows WHERE id = $1", wf).Scan(&status); err != nil {
		t.Fatalf("read workflow status: %v", err)
	}
	return status
}

func TestCommitIntegration_TerminalRowNoNotification(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
	wf := seedWorkflow(ctx, t, sqlDB)
	poisoned := seedTask(ctx, t, sqlDB, wf, eligibleSeedAt(2))
	dependent := seedTask(ctx, t, sqlDB, wf, taskSeed{state: "Pending"})
	if _, err := sqlDB.ExecContext(ctx, "INSERT INTO task_edges (prereq_id, dependent_id) VALUES ($1, $2)", poisoned, dependent); err != nil {
		t.Fatalf("insert task edge: %v", err)
	}
	dependentBefore := readTask(ctx, t, sqlDB, dependent)
	identity := testIdentity()
	claimed, ok, err := claimTask(ctx, sqlDB, identity, 30)
	if err != nil || !ok || claimed.id != poisoned || claimed.attemptCount != 3 {
		t.Fatalf("claimTask() = (%q, attempt %d, %v, %v), want the poisoned Task at attempt 3", claimed.id, claimed.attemptCount, ok, err)
	}
	l := lease{taskID: claimed.id, token: claimed.leaseToken, workerIdentity: identity}
	listen := listenEligible(ctx, t, urls)
	before := readTask(ctx, t, sqlDB, poisoned)

	outcome, err := commitTerminal(ctx, sqlDB, l, claimed.attemptCount)
	requireCommit(t, outcome, err, commitCommitted)

	after := readTask(ctx, t, sqlDB, poisoned)
	if after.state != string(task.StateFailed) || after.leaseToken.Valid {
		t.Fatalf("row %+v, want Failed with NULL lease_token", after)
	}
	expected := before
	expected.state, expected.leaseToken = after.state, after.leaseToken
	if after != expected {
		t.Fatalf("terminal commit changed another column:\n before %+v\n after  %+v", before, after)
	}
	requireNotifications(ctx, t, listen, sqlDB)
	// Since S-22 the terminal commit cascades: the dependent is Failed with only state changed, and
	// the Workflow is Failed (022/FR-003, FR-004, FR-007).
	wantDependent := dependentBefore
	wantDependent.state = string(task.StateFailed)
	if got := readTask(ctx, t, sqlDB, dependent); got != wantDependent {
		t.Fatalf("dependent Task:\n got  %+v\n want %+v (only state changed to Failed)", got, wantDependent)
	}
	if got := readWorkflowStatus(ctx, t, sqlDB, wf); got != "Failed" {
		t.Fatalf("Workflow status %q, want Failed", got)
	}
	if got, ok, err := claimTask(ctx, sqlDB, testIdentity(), 30); err != nil || ok {
		t.Fatalf("claimTask() after the terminal commit = (%q, %v, %v), want nothing claimed", got.id, ok, err)
	}
}

func TestCommitIntegration_CommitsWithMainPoolExhausted(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()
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
	if stats := pools.Main.Stats(); stats.MaxOpenConnections != 2 || stats.InUse != 2 {
		t.Fatalf("Main pool max open = %d, in use = %d; want 2 and 2 (exhausted)", stats.MaxOpenConnections, stats.InUse)
	}

	cases := []struct {
		name    string
		state   task.State
		notify  bool
		attempt int
		commit  func(ctx context.Context, l lease, n int) (commitOutcome, error)
	}{
		{"success", task.StateSucceeded, false, 0, func(ctx context.Context, l lease, n int) (commitOutcome, error) {
			return commitSuccess(ctx, pools.Heartbeat, l, n, `{}`)
		}},
		{"retry", task.StateEligible, true, 0, func(ctx context.Context, l lease, n int) (commitOutcome, error) {
			return commitRetry(ctx, pools.Heartbeat, l, n)
		}},
		{"terminal", task.StateFailed, false, 2, func(ctx context.Context, l lease, n int) (commitOutcome, error) {
			return commitTerminal(ctx, pools.Heartbeat, l, n)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := claimForCommit(ctx, t, sqlDB, seedWorkflow(ctx, t, sqlDB), eligibleSeedAt(tc.attempt))
			listen := listenEligible(ctx, t, urls)
			commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			outcome, err := tc.commit(commitCtx, l, tc.attempt+1)
			if errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("commit blocked on the exhausted Main pool: %v", err)
			}
			requireCommit(t, outcome, err, commitCommitted)
			if row := readTask(ctx, t, sqlDB, l.taskID); row.state != string(tc.state) || row.leaseToken.Valid {
				t.Fatalf("row %+v, want %s with NULL lease_token", row, tc.state)
			}
			if tc.notify {
				requireNotifications(ctx, t, listen, sqlDB, l.taskID)
			} else {
				requireNotifications(ctx, t, listen, sqlDB)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TC-108 amendment and TC-115: the running Worker commits.
// ---------------------------------------------------------------------------

// awaitCommitEntry waits, bounded, for the Daemon's commit entry for its seeded Task and returns it.
func (f *executionDaemonIntegration) awaitCommitEntry(t *testing.T) recordedEntry {
	t.Helper()
	var found recordedEntry
	waitWithin(t, f.logs.changed, readinessBound, "commit entry", func() bool {
		for _, e := range f.logs.snapshot() {
			if e.msg == msgTaskCommit && e.attrs["task_id"] == any(f.id) {
				found = e
				return true
			}
		}
		return false
	})
	return found
}

// requireCommitEntry awaits the commit entry and requires its outcome and state.
func (f *executionDaemonIntegration) requireCommitEntry(t *testing.T, outcome commitOutcome, state task.State) {
	t.Helper()
	e := f.awaitCommitEntry(t)
	if e.attrs["outcome"] != any(string(outcome)) || (state != "" && e.attrs["state"] != any(string(state))) {
		t.Fatalf("commit entry %v, want outcome %s and state %q", e.attrs, outcome, state)
	}
}

// requireCommittedSuccess awaits a committed success commit, then requires the row to be Succeeded
// with a NULL Lease token, the Daemon's identity kept, attempt_count 3 and the FR-008 result of the
// receiver's final answer, a 200 carrying body.
func (f *executionDaemonIntegration) requireCommittedSuccess(t *testing.T, body string) {
	t.Helper()
	f.requireCommitEntry(t, commitCommitted, task.StateSucceeded)
	row := readTask(t.Context(), t, f.sqlDB, f.id)
	want, err := encodeResultPayload(executionResult{outcome: executionSucceeded, statusCode: http.StatusOK, body: []byte(body)})
	if err != nil {
		t.Fatalf("encodeResultPayload: %v", err)
	}
	if row.state != string(task.StateSucceeded) || row.leaseToken.Valid || row.workerID.String != f.d.workerIdentity ||
		row.attemptCount != 3 || !row.resultPayload.Valid || !jsonEqual(t, []byte(row.resultPayload.String), []byte(want)) {
		t.Fatalf("row %+v, want Succeeded, NULL lease_token, worker_id kept, attempt 3, result %s", row, want)
	}
}

func TestCommitIntegration_DaemonCommitsSuccess(t *testing.T) {
	f := newExecutionDaemonIntegration(t, newRecordingReceiver(func(int, *http.Request) (int, string) {
		return http.StatusOK, `{"accepted":true}`
	}))
	stop := f.start(t)
	f.ticker.fire()
	f.requireCommittedSuccess(t, `{"accepted":true}`)
	stop()
}

func TestCommitIntegration_DaemonCommitsRetry(t *testing.T) {
	f := newExecutionDaemonIntegration(t, newRecordingReceiver(statusSequence(http.StatusInternalServerError)))
	setLease(t.Context(), t, f.sqlDB, f.id, "attempt_count = 0")
	stop := f.start(t)
	f.ticker.fire()
	f.requireCommitEntry(t, commitCommitted, task.StateEligible)
	stop()

	ctx := t.Context()
	row := readTask(ctx, t, f.sqlDB, f.id)
	if row.state != string(task.StateEligible) || row.leaseToken.Valid || row.workerID.Valid || row.attemptCount != 1 {
		t.Fatalf("row %+v, want Eligible at attempt 1 with NULL lease_token and worker_id", row)
	}
	var near bool
	if err := f.sqlDB.QueryRowContext(ctx,
		"SELECT abs(extract(epoch FROM next_eligible_at - (NOW() + INTERVAL '2 minutes'))) < 5 FROM tasks WHERE id = $1",
		f.id).Scan(&near); err != nil {
		t.Fatalf("read next_eligible_at: %v", err)
	}
	if !near {
		t.Error("next_eligible_at is not within 5 s of the commit time + 2 minutes")
	}
}

func TestCommitIntegration_DaemonSkipsAfterLeaseLoss(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	releaseReceiver := func() { once.Do(func() { close(release) }) }
	f := newExecutionDaemonIntegration(t, newRecordingReceiver(func(int, *http.Request) (int, string) {
		<-release // ignores the request context, so the answer arrives after the Lease is lost
		return http.StatusOK, "late"
	}))
	f.d.newReaperTicker = nil
	stop := f.start(t)
	t.Cleanup(releaseReceiver)
	f.ticker.fire()
	f.rr.waitForRequests(t, 1)
	waitWithin(t, f.tickers.created.changed, readinessBound, "heartbeat ticker created",
		func() bool { return f.tickers.created.Load() >= 1 })

	ctx := t.Context()
	expireLease(ctx, t, f.sqlDB, f.id)
	reclaimLikeReaper(ctx, t, f.sqlDB, f.id)
	reclaimed := readTask(ctx, t, f.sqlDB, f.id)
	f.tickers.fire()
	f.logs.waitForMessageCountWithin(t, msgLeaseLost, 1, readinessBound)
	releaseReceiver()
	f.requireCommitEntry(t, commitSkipped, "")
	stop()

	if row := readTask(ctx, t, f.sqlDB, f.id); row != reclaimed {
		t.Fatalf("row changed after the reclaim:\n reclaimed %+v\n after     %+v", reclaimed, row)
	}
	if reclaimed.state != string(task.StateEligible) || reclaimed.leaseToken.Valid {
		t.Fatalf("reclaimed row %+v, want Eligible with NULL lease_token", reclaimed)
	}
}
