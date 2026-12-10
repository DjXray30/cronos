package worker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// TC-95: the renewal operation. TC-96: the heartbeat loop and the heartbeat-derived context.
// ---------------------------------------------------------------------------

const (
	msgLeaseLost       = "worker lease lost"
	msgHeartbeatFailed = "worker heartbeat failed"
	testLeaseToken     = "lease-token-1"
)

var (
	errFakeRenewal      = errors.New("fake: renewal statement failed")
	errFakeInjected     = errors.New("fake: injected")
	errFakeRowsAffected = errors.New("fake: rows affected failed")
)

var testLease = lease{taskID: "task-1", token: testLeaseToken, workerIdentity: "worker-a"}

// newRenewalFakeDB opens a *sql.DB on a new renewal fake, closed in t.Cleanup.
func newRenewalFakeDB(t *testing.T) (*sql.DB, *renewalFakeConnector) {
	t.Helper()
	connector := newRenewalFakeConnector()
	sqlDB := sql.OpenDB(connector)
	t.Cleanup(func() {
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close fake pool: %v", err)
		}
	})
	return sqlDB, connector
}

// tddRenewalStatement extracts the first SQL block after "**Renewal:**" in docs/07, without the
// trailing semicolon.
func tddRenewalStatement(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../docs/07_technical_design_document.md")
	if err != nil {
		t.Fatalf("read TDD: %v", err)
	}
	_, section, ok := strings.Cut(string(raw), "**Renewal:**")
	if !ok {
		t.Fatal("TDD **Renewal:** marker not found")
	}
	_, block, ok := strings.Cut(section, "```sql")
	if !ok {
		t.Fatal("TDD renewal SQL block not found")
	}
	block, _, ok = strings.Cut(block, "```")
	if !ok {
		t.Fatal("TDD renewal SQL block not terminated")
	}
	return strings.TrimSuffix(strings.TrimSpace(block), ";")
}

func TestRenewLease_StatementMatchesTDD(t *testing.T) {
	if got, want := collapseWhitespace(renewalStatement), collapseWhitespace(tddRenewalStatement(t)); got != want {
		t.Fatalf("renewalStatement differs from TDD §4:\n got  %q\n want %q", got, want)
	}
	sqlDB, connector := newRenewalFakeDB(t)
	if _, err := renewLease(t.Context(), sqlDB, testLease, 30); err != nil {
		t.Fatalf("renewLease: %v", err)
	}
	if stmts := connector.recorded(); len(stmts) != 1 || stmts[0].query != renewalStatement {
		t.Errorf("recorded statements %+v, want exactly renewalStatement", stmts)
	}
}

func TestRenewLease_ParametersInTDDOrder(t *testing.T) {
	sqlDB, connector := newRenewalFakeDB(t)
	if _, err := renewLease(t.Context(), sqlDB, testLease, 30); err != nil {
		t.Fatalf("renewLease: %v", err)
	}
	stmts := connector.recorded()
	if len(stmts) != 1 {
		t.Fatalf("recorded %d statements, want 1", len(stmts))
	}
	want := []driver.Value{30, "task-1", testLeaseToken, "worker-a"}
	if !reflect.DeepEqual(stmts[0].args, want) {
		t.Errorf("args = %#v, want %#v", stmts[0].args, want)
	}
}

func TestRenewLease_Outcomes(t *testing.T) {
	tests := []struct {
		name        string
		resp        renewalResponse
		wantRenewed bool
		wantIs      error
		wantPrefix  string
		wantText    string
	}{
		{name: "one row renewed", resp: renewalResponse{rowsAffected: 1}, wantRenewed: true},
		{name: "zero rows lost", resp: renewalResponse{rowsAffected: 0}},
		{name: "statement error", resp: renewalResponse{err: errFakeInjected}, wantIs: errFakeInjected, wantPrefix: "worker: renewal: statement: "},
		{
			name: "rows affected error", resp: renewalResponse{rowsAffectedErr: errFakeRowsAffected},
			wantIs: errFakeRowsAffected, wantPrefix: "worker: renewal: rows affected: ",
		},
		{
			name: "two rows", resp: renewalResponse{rowsAffected: 2}, wantIs: errUnexpectedRenewalRowCount,
			wantText: "worker: renewal: unexpected matched row count: 2 rows matched, want 0 or 1",
		},
		{
			name: "negative count", resp: renewalResponse{rowsAffected: -1}, wantIs: errUnexpectedRenewalRowCount,
			wantText: "worker: renewal: unexpected matched row count: -1 rows matched, want 0 or 1",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sqlDB, connector := newRenewalFakeDB(t)
			connector.setRespond(func(int) renewalResponse { return tc.resp })
			renewed, err := renewLease(t.Context(), sqlDB, testLease, 30)
			if renewed != tc.wantRenewed {
				t.Errorf("renewed = %v, want %v", renewed, tc.wantRenewed)
			}
			if tc.wantIs == nil {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tc.wantIs) {
				t.Fatalf("err = %v, want errors.Is %v", err, tc.wantIs)
			}
			if tc.wantPrefix != "" && !strings.HasPrefix(err.Error(), tc.wantPrefix) {
				t.Errorf("err %q, want prefix %q", err, tc.wantPrefix)
			}
			if tc.wantText != "" && err.Error() != tc.wantText {
				t.Errorf("err %q, want %q", err, tc.wantText)
			}
			if strings.Contains(err.Error(), testLeaseToken) {
				t.Errorf("err %q contains the Lease token", err)
			}
		})
	}
}

func TestRenewLease_SingleStatementNoTransaction(t *testing.T) {
	sqlDB, connector := newRenewalFakeDB(t)
	if _, err := renewLease(t.Context(), sqlDB, testLease, 30); err != nil {
		t.Fatalf("renewLease: %v", err)
	}
	if n := len(connector.recorded()); n != 1 {
		t.Errorf("recorded %d statements, want 1", n)
	}
	if n := connector.counts().begins; n != 0 {
		t.Errorf("begins = %d, want 0", n)
	}
}

func TestRenewLease_RejectsInvalidInput(t *testing.T) {
	sqlDB, connector := newRenewalFakeDB(t)
	with := func(edit func(l *lease)) lease {
		l := testLease
		edit(&l)
		return l
	}
	tests := []struct {
		name string
		ds   renewalDatastore
		l    lease
		ttl  int
		want string
	}{
		{"nil datastore", nil, testLease, 30, "Datastore handle is nil"},
		{"empty task id", sqlDB, with(func(l *lease) { l.taskID = "" }), 30, "Task id is empty"},
		{"empty token", sqlDB, with(func(l *lease) { l.token = "" }), 30, "Lease token is empty"},
		{"empty identity", sqlDB, with(func(l *lease) { l.workerIdentity = "" }), 30, "Worker identity is empty"},
		{"blank identity", sqlDB, with(func(l *lease) { l.workerIdentity = "   " }), 30, "Worker identity is empty"},
		{
			"identity of 256 runes", sqlDB, with(func(l *lease) { l.workerIdentity = strings.Repeat("é", 256) }), 30,
			"Worker identity exceeds 255 characters (got 256)",
		},
		{"TTL zero", sqlDB, testLease, 0, "Lease TTL must be greater than 0 (got 0)"},
		{"TTL negative", sqlDB, testLease, -1, "Lease TTL must be greater than 0 (got -1)"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			renewed, err := renewLease(t.Context(), tc.ds, tc.l, tc.ttl)
			if renewed || !errors.Is(err, errInvalidRenewalInput) {
				t.Fatalf("renewLease() = (%v, %v), want (false, errInvalidRenewalInput)", renewed, err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err %q, want it to name %q", err, tc.want)
			}
			if strings.Contains(err.Error(), testLeaseToken) {
				t.Errorf("err %q contains the Lease token", err)
			}
		})
	}
	// No rejected input reached the Datastore.
	if c, n := connector.counts().connects, len(connector.recorded()); c != 0 || n != 0 {
		t.Fatalf("after the invalid inputs: connects = %d, statements = %d; want 0 and 0", c, n)
	}
	t.Run("identity of 255 runes accepted", func(t *testing.T) {
		l := with(func(l *lease) { l.workerIdentity = strings.Repeat("é", 255) })
		if _, err := renewLease(t.Context(), sqlDB, l, 30); err != nil {
			t.Fatalf("renewLease: %v", err)
		}
		if c, n := connector.counts().connects, len(connector.recorded()); c != 1 || n != 1 {
			t.Errorf("connects = %d, statements = %d; want 1 and 1", c, n)
		}
	})
}

func TestRenewLease_ContextAlreadyDone(t *testing.T) {
	past, cancelPast := context.WithDeadline(t.Context(), time.Now().Add(-time.Hour))
	t.Cleanup(cancelPast)
	for name, ctx := range map[string]context.Context{"cancelled": cancelledContext(), "past deadline": past} {
		t.Run(name, func(t *testing.T) {
			sqlDB, connector := newRenewalFakeDB(t)
			renewed, err := renewLease(ctx, sqlDB, testLease, 30)
			if renewed || err == nil || !errors.Is(err, ctx.Err()) {
				t.Fatalf("renewLease() = (%v, %v), want (false, %v)", renewed, err, ctx.Err())
			}
			if n := connector.counts().connects; n != 0 {
				t.Errorf("connects = %d, want 0", n)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TC-96 harness: holdClaimedTask on a New() Daemon whose fields are set as in S-10, with fake
// heartbeat tickers, fake renewal bounds and a stepRecorder.
// ---------------------------------------------------------------------------

var testHeldTask = claimedTask{id: "task-1", payload: []byte(`{"k":"v"}`), leaseToken: testLeaseToken, attemptCount: 1, workflowID: "workflow-1"}

type heartbeatHarness struct {
	d             *Daemon
	mainConn      *claimFakeConnector
	heartbeatConn *renewalFakeConnector
	tickers       *fakeRetryTimers
	bounds        *fakeRenewalBounds
	step          *stepRecorder
	logs          *logStore
}

func newHeartbeatHarness(t *testing.T) *heartbeatHarness {
	t.Helper()
	pools, mainConn, heartbeatConn := newHeartbeatFakePools(t)
	logger, logs := newRecordingLogger()
	h := &heartbeatHarness{
		d: New(), mainConn: mainConn, heartbeatConn: heartbeatConn,
		tickers: newFakeRetryTimers(), bounds: newFakeRenewalBounds(), step: newStepRecorder(true), logs: logs,
	}
	h.d.cfg, h.d.pools, h.d.logger = validConfig(), pools, logger
	h.d.newHeartbeatTicker = h.tickers.factory
	h.d.withRenewalBound = h.bounds.withBound
	h.d.handleClaimedTask = h.step.step
	return h
}

// hold runs holdClaimedTask on a test goroutine and returns a channel closed when it returns. It
// waits until the step has entered and the heartbeat ticker exists.
func (h *heartbeatHarness) hold(ctx context.Context, t *testing.T) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.d.holdClaimedTask(ctx, testHeldTask)
	}()
	<-h.step.entered
	h.tickers.waitCreated(t, 1)
	return done
}

// tick fires the heartbeat ticker and waits until renewal k has been sent.
func (h *heartbeatHarness) tick(t *testing.T, k int) {
	t.Helper()
	h.tickers.waitCreated(t, 1)
	h.tickers.fire()
	h.heartbeatConn.waitForStatements(t, k)
}

// tickInFlight answers renewal k with a hook that blocks until its context ends, fires, and waits
// until that renewal is inside the driver under bound k-1.
func (h *heartbeatHarness) tickInFlight(t *testing.T, k int) {
	t.Helper()
	h.answer(k, renewalResponse{hook: func(ctx context.Context) { <-ctx.Done() }})
	h.tickers.waitCreated(t, 1)
	h.tickers.fire()
	h.bounds.waitCreated(t, int64(k))
	h.heartbeatConn.waitForStatements(t, k)
}

// answer makes renewal call k return resp; every other call renews one row.
func (h *heartbeatHarness) answer(k int, resp renewalResponse) {
	answerRenewal(h.heartbeatConn, k, resp)
}

// answerRenewal makes c's renewal call k return resp; every other call renews one row.
func answerRenewal(c *renewalFakeConnector, k int, resp renewalResponse) {
	c.setRespond(func(call int) renewalResponse {
		if call == k {
			return resp
		}
		return renewalResponse{rowsAffected: 1}
	})
}

// assertNoFurtherRenewal applies the post-end tick rule: one more fire, then the ticker is stopped
// and no renewal was added.
func (h *heartbeatHarness) assertNoFurtherRenewal(t *testing.T) {
	t.Helper()
	before := len(h.heartbeatConn.recorded())
	h.tickers.fire()
	if !h.tickers.allStopped() {
		t.Error("heartbeat ticker not stopped after the heartbeat ended")
	}
	if after := len(h.heartbeatConn.recorded()); after != before {
		t.Errorf("renewals went from %d to %d after the heartbeat ended", before, after)
	}
}

func (h *heartbeatHarness) assertMainUnused(t *testing.T) {
	t.Helper()
	if n := len(h.mainConn.recorded()); n != 0 {
		t.Errorf("Main pool received %d statements, want 0", n)
	}
}

func (h *heartbeatHarness) heartbeatWarnings() int {
	return h.logs.countMessage(msgLeaseLost) + h.logs.countMessage(msgHeartbeatFailed)
}

// assertNeitherCause requires the step's context cause to match neither heartbeat sentinel.
func assertNeitherCause(t *testing.T, cause error) {
	t.Helper()
	if errors.Is(cause, errLeaseLost) || errors.Is(cause, errHeartbeatFailed) {
		t.Errorf("cause = %v, want neither errLeaseLost nor errHeartbeatFailed", cause)
	}
}

func TestHeartbeat_RenewsOncePerTick(t *testing.T) {
	h := newHeartbeatHarness(t)
	done := h.hold(t.Context(), t)
	if got := h.tickers.duration(0); got != 10*time.Second {
		t.Errorf("heartbeat ticker period = %s, want 10s", got)
	}
	if n := len(h.heartbeatConn.recorded()); n != 0 {
		t.Fatalf("%d renewals before the first tick, want 0", n)
	}
	if !reflect.DeepEqual(h.step.task, testHeldTask) {
		t.Errorf("step task = %+v, want %+v", h.step.task, testHeldTask)
	}
	const ticks = 3
	for k := 1; k <= ticks; k++ {
		h.tick(t, k)
		if err := h.step.ctxErr(); err != nil {
			t.Fatalf("step context ended after tick %d: %v", k, err)
		}
	}
	stmts := h.heartbeatConn.recorded()
	if len(stmts) != ticks {
		t.Fatalf("%d renewals, want %d", len(stmts), ticks)
	}
	want := []driver.Value{30, "task-1", testLeaseToken, h.d.workerIdentity}
	for i, s := range stmts {
		if s.query != renewalStatement || !reflect.DeepEqual(s.args, want) {
			t.Errorf("renewal %d = %q %#v, want renewalStatement %#v", i+1, s.query, s.args, want)
		}
	}
	h.assertMainUnused(t)
	close(h.step.release)
	<-done
	if !h.tickers.allStopped() {
		t.Error("heartbeat ticker not stopped")
	}
}

func TestHeartbeat_BoundIsIntervalAndReleased(t *testing.T) {
	h := newHeartbeatHarness(t)
	done := h.hold(t.Context(), t)
	h.tick(t, 1)
	h.tick(t, 2) // renewal 1 has finished, so its bound is released, once renewal 2 is sent.
	if n := h.bounds.count(); n != 2 {
		t.Fatalf("%d bounds, want 2", n)
	}
	for i := range 2 {
		if got := h.bounds.duration(i); got != 10*time.Second {
			t.Errorf("bound %d = %s, want 10s", i, got)
		}
	}
	close(h.step.release)
	<-done
	if !h.bounds.allReleased() {
		t.Error("a renewal bound was not released")
	}
}

func TestHeartbeat_OrdinaryEndingsCarryNoCause(t *testing.T) {
	tests := []struct {
		name     string
		inFlight bool
		byParent bool
	}{
		{"step released while waiting", false, false},
		{"parent cancelled while waiting", false, true},
		{"step released during renewal", true, false},
		{"parent cancelled during renewal", true, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newHeartbeatHarness(t)
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			done := h.hold(ctx, t)
			if tc.inFlight {
				h.tickInFlight(t, 1)
			}
			if tc.byParent {
				cancel()
			} else {
				close(h.step.release)
			}
			<-done
			assertNeitherCause(t, h.step.ctxCause())
			if n := h.heartbeatWarnings(); n != 0 {
				t.Errorf("%d heartbeat warnings, want 0", n)
			}
			if !h.bounds.allReleased() {
				t.Error("a renewal bound was not released")
			}
			h.assertNoFurtherRenewal(t)
		})
	}
}

func TestHeartbeat_LeaseLostCancelsWithCause(t *testing.T) {
	h := newHeartbeatHarness(t)
	h.answer(2, renewalResponse{rowsAffected: 0})
	done := h.hold(t.Context(), t)
	h.tick(t, 1)
	h.tickers.fire()
	entry := h.logs.waitForMessage(t, msgLeaseLost)
	<-h.step.exited
	cause := h.step.ctxCause()
	if !errors.Is(cause, errLeaseLost) || errors.Is(cause, errHeartbeatFailed) {
		t.Errorf("cause = %v, want errLeaseLost only", cause)
	}
	if !h.step.cancelled.Load() {
		t.Error("step context was not cancelled")
	}
	if entry.level != slog.LevelWarn || len(entry.attrs) != 2 || entry.attrs["task_id"] != any("task-1") ||
		entry.attrs["workflow_id"] != any("workflow-1") {
		t.Errorf("entry = %+v, want WARN with only task_id=task-1 and workflow_id=workflow-1", entry)
	}
	if n, m := h.logs.countMessage(msgLeaseLost), h.logs.countMessage(msgHeartbeatFailed); n != 1 || m != 0 {
		t.Errorf("lease-lost warnings %d, heartbeat-failed warnings %d; want 1 and 0", n, m)
	}
	<-done // the heartbeat has returned, so its deferred ticker.Stop has run
	h.assertNoFurtherRenewal(t)
}

func TestHeartbeat_FailureCancelsWithCause(t *testing.T) {
	tests := []struct {
		name      string
		resp      renewalResponse
		expire    bool
		wantIs    error
		wantError string
	}{
		{
			name: "statement error", resp: renewalResponse{err: errFakeRenewal}, wantIs: errFakeRenewal,
			wantError: "worker: renewal: statement: fake: renewal statement failed",
		},
		{
			name: "bound expired", expire: true, wantIs: context.DeadlineExceeded,
			wantError: "worker: renewal: statement: renewal fake: context deadline exceeded",
		},
		{
			name: "rows affected error", resp: renewalResponse{rowsAffectedErr: errFakeRowsAffected}, wantIs: errFakeRowsAffected,
			wantError: "worker: renewal: rows affected: fake: rows affected failed",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newHeartbeatHarness(t)
			done := h.hold(t.Context(), t)
			if tc.expire {
				h.tickInFlight(t, 1)
				h.bounds.expire(0)
			} else {
				h.answer(1, tc.resp)
				h.tickers.fire()
			}
			entry := h.logs.waitForMessage(t, msgHeartbeatFailed)
			<-h.step.exited
			cause := h.step.ctxCause()
			if !errors.Is(cause, errHeartbeatFailed) || !errors.Is(cause, tc.wantIs) || errors.Is(cause, errLeaseLost) {
				t.Errorf("cause = %v, want errHeartbeatFailed and %v, not errLeaseLost", cause, tc.wantIs)
			}
			if entry.level != slog.LevelWarn || len(entry.attrs) != 3 || entry.attrs["task_id"] != any("task-1") ||
				entry.attrs["workflow_id"] != any("workflow-1") || entry.attrs["error"] != any(tc.wantError) {
				t.Errorf("entry = %+v, want WARN task_id=task-1 workflow_id=workflow-1 error=%q", entry, tc.wantError)
			}
			if n, m := h.logs.countMessage(msgHeartbeatFailed), h.logs.countMessage(msgLeaseLost); n != 1 || m != 0 {
				t.Errorf("heartbeat-failed warnings %d, lease-lost warnings %d; want 1 and 0", n, m)
			}
			<-done // the heartbeat has returned, so its deferred ticker.Stop has run
			h.assertNoFurtherRenewal(t)
			if !h.bounds.allReleased() {
				t.Error("a renewal bound was not released")
			}
		})
	}
}

func TestHeartbeat_StopsTickerAndBoundsOnEveryEnding(t *testing.T) {
	endings := []struct {
		name string
		end  func(h *heartbeatHarness, cancel context.CancelFunc)
	}{
		{"step return", func(h *heartbeatHarness, _ context.CancelFunc) { close(h.step.release) }},
		{"parent cancellation", func(_ *heartbeatHarness, cancel context.CancelFunc) { cancel() }},
		{"lease lost", func(h *heartbeatHarness, _ context.CancelFunc) {
			h.answer(2, renewalResponse{rowsAffected: 0})
			h.tickers.fire()
		}},
		{"heartbeat failed", func(h *heartbeatHarness, _ context.CancelFunc) {
			h.answer(2, renewalResponse{err: errFakeRenewal})
			h.tickers.fire()
		}},
	}
	for _, tc := range endings {
		t.Run(tc.name, func(t *testing.T) {
			h := newHeartbeatHarness(t)
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			done := h.hold(ctx, t)
			h.tick(t, 1)
			tc.end(h, cancel)
			<-done
			if !h.tickers.allStopped() {
				t.Error("heartbeat ticker not stopped")
			}
			if !h.bounds.allReleased() {
				t.Error("a renewal bound was not released")
			}
			if n := h.d.liveGoroutines.Load(); n != 0 {
				t.Errorf("liveGoroutines = %d, want 0", n)
			}
		})
	}
}
