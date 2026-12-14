package worker

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cronos/internal/db"
	"cronos/internal/task"
)

// ---------------------------------------------------------------------------
// TC-151: the claim gate (023 research R-05). Unit tests only: fake pools, a recording logger, fake
// tickers and a fake drain timer. Every hold is a channel; nothing sleeps.
// ---------------------------------------------------------------------------

const (
	msgLoopStarted        = "worker loop started"
	msgStopObserved       = "worker stop signal observed"
	gateHoldReadA   int32 = 1
	gateHoldReadB   int32 = 2
	holdTrials            = 1000
)

var (
	errFakeGateBegin    = errors.New("fake: begin failed")
	errFakeGateRollback = errors.New("fake: rollback failed")
)

// gateHold wraps a claim-gate read. Call target (1-based: 1 is Read A, 2 is Read B) closes arrived
// and blocks until release is closed, then reads inner. The hold comes before the read, so the read
// sees whatever the loop did while the attempt was held. Every other call reads inner at once.
type gateHold struct {
	target  int32
	arrived chan struct{}
	release chan struct{}
	inner   func() bool
	calls   atomic.Int32
}

func newGateHold(target int32, inner func() bool) *gateHold {
	return &gateHold{target: target, arrived: make(chan struct{}), release: make(chan struct{}), inner: inner}
}

func (g *gateHold) read() bool {
	if g.calls.Add(1) == g.target {
		close(g.arrived)
		<-g.release
	}
	return g.inner()
}

// countGateReads replaces d.readClaimGate with a wrapper around inner that counts its calls.
func countGateReads(d *Daemon, inner func() bool) *atomic.Int32 {
	var calls atomic.Int32
	d.readClaimGate = func() bool {
		calls.Add(1)
		return inner()
	}
	return &calls
}

// oneClaimRow is the Main fake's answer for a claimed Task.
func oneClaimRow() claimResponse {
	return claimResponse{row: []driver.Value{
		testClaimTaskID, []byte(`{}`), "0b7d5e2c-3f41-4a8b-b9c0-1d2e3f4a5b6c", int64(1),
		"5d0c3b9a-2e14-4f6a-8b7c-9d0e1f2a3b4c",
	}}
}

// claimAttemptEntries returns every "worker claim attempt" entry.
func claimAttemptEntries(logs *logStore) []recordedEntry {
	var out []recordedEntry
	for _, e := range logs.snapshot() {
		if e.msg == msgClaimAttempt {
			out = append(out, e)
		}
	}
	return out
}

// assertSingleSweepClaim requires exactly one claim-attempt entry, at debug level, with source
// sweep and outcome, and with a task_id only when wantTaskID is not empty.
func assertSingleSweepClaim(t *testing.T, logs *logStore, outcome claimOutcome, wantTaskID string) {
	t.Helper()
	entries := claimAttemptEntries(logs)
	if len(entries) != 1 {
		t.Fatalf("claim attempt entries = %+v, want exactly one", entries)
	}
	want := []slog.Attr{slog.String("source", string(triggerSweep)), slog.String("outcome", string(outcome))}
	if wantTaskID != "" {
		want = append(want, slog.String("task_id", wantTaskID))
	}
	if e := entries[0]; e.level != slog.LevelDebug || !slogAttrsEqual(e.ordered, want) {
		t.Errorf("claim attempt entry = %s %v, want DEBUG %v", e.level, e.ordered, want)
	}
}

// requireNoWarnings fails if anything was logged at warn level or above.
func requireNoWarnings(t *testing.T, logs *logStore) {
	t.Helper()
	if entries := entriesAtOrAbove(logs, slog.LevelWarn); len(entries) != 0 {
		t.Errorf("entries at warn or above = %+v, want none", entries)
	}
}

// stopPathName names a stop path for a subtest.
func stopPathName(viaShutdown bool) string {
	if viaShutdown {
		return "shutdown"
	}
	return "rootCancel"
}

// ---------------------------------------------------------------------------
// The decorator alone (contract §2).
// ---------------------------------------------------------------------------

// scriptedGate answers successive gate reads from answers and counts them.
type scriptedGate struct {
	answers []bool
	calls   int
}

func (g *scriptedGate) read() bool {
	g.calls++
	return g.answers[g.calls-1]
}

func TestGatedClaimDatastore_Reads(t *testing.T) {
	cases := []struct {
		name        string
		answers     []bool
		beginErr    error
		rollbackErr error
		wantTx      bool
		// wantIs must match the error; wantText, if set, must be in it.
		wantIs   error
		wantText string
		// wantExact requires the error text to be exactly wantIs's (no further wrap).
		wantExact  bool
		wantCounts claimFakeCounts
	}{
		{
			name: "open at A and B passes the transaction through", answers: []bool{true, true}, wantTx: true,
			wantCounts: claimFakeCounts{connects: 1, begins: 1},
		},
		{name: "closed at A touches nothing", answers: []bool{false}, wantIs: errClaimGateClosed},
		{
			name: "open at A, closed at B rolls back", answers: []bool{true, false}, wantIs: errClaimGateClosed,
			wantCounts: claimFakeCounts{connects: 1, begins: 1, rollbacks: 1},
		},
		{
			name: "begin error is returned unchanged and B is not read", answers: []bool{true},
			beginErr: errFakeGateBegin, wantIs: errFakeGateBegin, wantExact: true,
			wantCounts: claimFakeCounts{connects: 1, begins: 1},
		},
		{
			name: "rollback error at B is wrapped and is not the sentinel", answers: []bool{true, false},
			rollbackErr: errFakeGateRollback, wantIs: errFakeGateRollback,
			wantText:   "rollback after the claim gate closed",
			wantCounts: claimFakeCounts{connects: 1, begins: 1, rollbacks: 1},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn := newClaimFakeConnector()
			conn.beginErr, conn.rollbackErr = tc.beginErr, tc.rollbackErr
			gate := &scriptedGate{answers: tc.answers}
			tx, err := gatedClaimDatastore{ds: newClaimFakeDB(t, conn), gateOpen: gate.read}.BeginTx(t.Context(), nil)
			checkGatedBegin(t, tx != nil, err, tc.wantTx, tc.wantIs, tc.wantText, tc.wantExact)
			if tx != nil {
				// The test's own rollback, so the pool can close; it is not counted below.
				if err := db.RollbackUnlessDone(tx); err != nil {
					t.Fatalf("rollback: %v", err)
				}
				tc.wantCounts.rollbacks++
			}
			if gate.calls != len(tc.answers) {
				t.Errorf("gate read %d times, want %d", gate.calls, len(tc.answers))
			}
			if c := conn.counts(); c != tc.wantCounts {
				t.Errorf("counts = %+v, want %+v", c, tc.wantCounts)
			}
			if n := len(conn.recorded()); n != 0 {
				t.Errorf("%d statements, want 0", n)
			}
		})
	}
}

// checkGatedBegin checks one BeginTx result against the contract §2 expectations.
func checkGatedBegin(t *testing.T, gotTx bool, err error, wantTx bool, wantIs error, wantText string, wantExact bool) {
	t.Helper()
	switch {
	case wantTx:
		if !gotTx || err != nil {
			t.Fatalf("BeginTx() = tx %v, %v; want a transaction and nil", gotTx, err)
		}
		return
	case gotTx || !errors.Is(err, wantIs):
		t.Fatalf("BeginTx() = tx %v, %v; want nil and an error matching %v", gotTx, err, wantIs)
	}
	if wantExact && err.Error() != wantIs.Error() {
		t.Errorf("error %q, want %q unchanged", err, wantIs)
	}
	if wantText != "" && !strings.Contains(err.Error(), wantText) {
		t.Errorf("error %q does not contain %q", err, wantText)
	}
	if !errors.Is(wantIs, errClaimGateClosed) && errors.Is(err, errClaimGateClosed) {
		t.Errorf("error %v matches errClaimGateClosed", err)
	}
}

// ---------------------------------------------------------------------------
// Hold-point trials (Story 3 scenarios 1, 2 and 6; SC-004 unit clause).
// ---------------------------------------------------------------------------

func TestClaimGate_StopBeforeReadA(t *testing.T) { runHoldPointTrials(t, gateHoldReadA) }

func TestClaimGate_StopBeforeReadB(t *testing.T) { runHoldPointTrials(t, gateHoldReadB) }

func runHoldPointTrials(t *testing.T, target int32) {
	t.Helper()
	for _, viaShutdown := range []bool{false, true} {
		t.Run(stopPathName(viaShutdown), func(t *testing.T) {
			pools, mainConn, _ := newClaimFakePools(t)
			mainConn.respond = func(int) claimResponse { return oneClaimRow() }
			for trial := range holdTrials {
				holdPointTrial(t, pools, mainConn, target, viaShutdown)
				if t.Failed() {
					t.Fatalf("trial %d failed", trial)
				}
			}
		})
	}
}

// holdPointTrial holds one sweep-started claim attempt at target, raises the stop, waits until the
// loop has observed it and releases the attempt. The fake pools are shared with the subtest's other
// trials, so every count is checked as a delta.
func holdPointTrial(t *testing.T, pools *db.Pools, mainConn *claimFakeConnector, target int32, viaShutdown bool) {
	t.Helper()
	before := mainConn.counts()
	nStmt := len(mainConn.recorded())
	td := newTestDaemon(t, pools)
	useProductionHandlers(td)
	hold := newGateHold(target, td.d.claimGateIsOpen)
	td.d.readClaimGate = hold.read

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := startRun(ctx, t, td)
	td.logs.waitForMessage(t, msgLoopStarted)
	td.ticker.fire()
	<-hold.arrived
	if target == gateHoldReadB {
		if c := mainConn.counts(); c.begins-before.begins != 1 || len(mainConn.recorded()) != nStmt {
			t.Errorf("at Read B: begins delta %d, statements delta %d; want 1 and 0",
				c.begins-before.begins, len(mainConn.recorded())-nStmt)
		}
	}
	shutdown := raiseStop(t, td, cancel, viaShutdown)
	td.logs.waitForMessage(t, msgStopObserved)
	close(hold.release)
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if err := <-shutdown; err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}

	if n := len(mainConn.recorded()) - nStmt; n != 0 {
		t.Errorf("%d claim statements sent, want 0", n)
	}
	assertHoldPointDeltas(t, target, before, mainConn.counts())
	assertStoppedAttempt(t, td)
}

// assertHoldPointDeltas checks the Main fake's count deltas for one hold-point trial: nothing at
// Read A; one begin and its rollback at Read B, on a connection that may be reused.
func assertHoldPointDeltas(t *testing.T, target int32, before, after claimFakeCounts) {
	t.Helper()
	begins, rollbacks, commits, connects := after.begins-before.begins, after.rollbacks-before.rollbacks,
		after.commits-before.commits, after.connects-before.connects
	switch target {
	case gateHoldReadA:
		if begins != 0 || rollbacks != 0 || commits != 0 || connects != 0 {
			t.Errorf("at A: deltas begins=%d rollbacks=%d commits=%d connects=%d, want all 0",
				begins, rollbacks, commits, connects)
		}
	case gateHoldReadB:
		if begins != 1 || rollbacks != 1 || commits != 0 || connects > 1 {
			t.Errorf("at B: deltas begins=%d rollbacks=%d commits=%d connects=%d, want 1, 1, 0, 0 or 1",
				begins, rollbacks, commits, connects)
		}
	}
}

// assertStoppedAttempt checks a finished hold-point trial: one stopped claim entry and no warning,
// a drain timer created but never fired, no goroutine left and the gate closed.
func assertStoppedAttempt(t *testing.T, td *testDaemon) {
	t.Helper()
	assertSingleSweepClaim(t, td.logs, claimOutcomeStopped, "")
	if n := td.logs.countMessage(msgClaimFailed); n != 0 {
		t.Errorf("%d %q entries, want 0", n, msgClaimFailed)
	}
	requireNoWarnings(t, td.logs)
	if n := td.drain.calls.Load(); n != 1 {
		t.Errorf("drain timer created %d times, want 1", n)
	}
	if n := len(td.drain.ch); n != 0 {
		t.Errorf("drain timer fired %d times, want 0", n)
	}
	if n := td.d.liveGoroutines.Load(); n != 0 {
		t.Errorf("liveGoroutines = %d after Run, want 0", n)
	}
	if td.d.claimGateIsOpen() {
		t.Error("claim gate open after the stop was observed")
	}
}

// ---------------------------------------------------------------------------
// Gate state and the open-gate claim (Story 3 scenario 7; FR-003, FR-006).
// ---------------------------------------------------------------------------

// openGateClaim runs one claimOneTask on an initialized Daemon whose Main fake answers one row, with
// the claimed Task's step stubbed and the heartbeat ticker never fired, and checks that the claim is
// exactly what it was before the gate existed. It returns how often the gate was read, or -1 when
// d.readClaimGate is nil.
func openGateClaim(t *testing.T, d *Daemon, mainConn *claimFakeConnector, heartbeatConn *renewalFakeConnector, logs *logStore) int32 {
	t.Helper()
	mainConn.respond = func(int) claimResponse { return oneClaimRow() }
	d.handleClaimedTask = func(context.Context, claimedTask) (executionResult, bool) { return executionResult{}, false }
	d.newHeartbeatTicker = newFakeTicker().factory()
	reads := int32(-1)
	var calls *atomic.Int32
	if d.readClaimGate != nil {
		calls = countGateReads(d, d.readClaimGate)
	}

	d.claimOneTask(t.Context(), triggerSweep)

	assertSingleSweepClaim(t, logs, claimOutcomeClaimed, testClaimTaskID)
	requireNoWarnings(t, logs)
	if c := mainConn.counts(); c != (claimFakeCounts{connects: 1, begins: 1, commits: 1}) {
		t.Errorf("Main counts = %+v, want 1 connect, 1 begin, 1 commit, 0 rollbacks", c)
	}
	stmts := mainConn.recorded()
	if len(stmts) != 1 || stmts[0].query != claimStatement || len(stmts[0].args) != 3 {
		t.Fatalf("Main statements = %+v, want exactly one claimStatement with 3 args", stmts)
	}
	token, _ := stmts[0].args[1].(string)
	if stmts[0].args[0] != any(d.workerIdentity) || !v4UUIDPattern.MatchString(token) || stmts[0].args[2] != any(30) {
		t.Errorf("claim args = %#v, want [%q, <v4 token>, 30]", stmts[0].args, d.workerIdentity)
	}
	if c := heartbeatConn.counts(); c != (renewalFakeCounts{}) || len(heartbeatConn.recorded()) != 0 {
		t.Errorf("Heartbeat counts = %+v with %d statements, want nothing", c, len(heartbeatConn.recorded()))
	}
	if calls != nil {
		reads = calls.Load()
	}
	return reads
}

func TestClaimGate_OpenUntilStopObserved(t *testing.T) {
	t.Run("open after New and Init", func(t *testing.T) {
		if !New().claimGateIsOpen() {
			t.Error("claim gate closed after New")
		}
		d, _, _, _ := newInitClaimDaemon(t)
		if !d.claimGateIsOpen() {
			t.Error("claim gate closed after Init")
		}
	})

	for _, viaShutdown := range []bool{false, true} {
		t.Run("open while Running, closed after "+stopPathName(viaShutdown), func(t *testing.T) {
			td, _ := newClaimTestDaemon(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := startRun(ctx, t, td)
			td.logs.waitForMessage(t, msgLoopStarted)
			if !td.d.claimGateIsOpen() {
				t.Error("claim gate closed while Running")
			}
			shutdown := raiseStop(t, td, cancel, viaShutdown)
			td.logs.waitForMessage(t, msgStopObserved)
			if td.d.claimGateIsOpen() {
				t.Error("claim gate open once the stop was observed")
			}
			if err := <-result; err != nil {
				t.Fatalf("Run() = %v, want nil", err)
			}
			if err := <-shutdown; err != nil {
				t.Fatalf("Shutdown() = %v, want nil", err)
			}
			if td.d.claimGateIsOpen() {
				t.Error("claim gate open after Run returned")
			}
		})
	}

	t.Run("Shutdown before Run closes it", func(t *testing.T) {
		initialized, _, _, _ := newInitClaimDaemon(t)
		for name, d := range map[string]*Daemon{"Uninitialized": New(), "Initialized": initialized} {
			if err := d.Shutdown(t.Context()); err != nil {
				t.Fatalf("%s: Shutdown() = %v, want nil", name, err)
			}
			if d.claimGateIsOpen() {
				t.Errorf("%s: claim gate open after Shutdown", name)
			}
			if err := d.Run(t.Context()); !errors.Is(err, ErrStopped) {
				t.Errorf("%s: Run() after Shutdown = %v, want ErrStopped", name, err)
			}
		}
	})

	t.Run("open-gate claim is unchanged", func(t *testing.T) {
		d, mainConn, heartbeatConn, logs := newInitClaimDaemon(t)
		if reads := openGateClaim(t, d, mainConn, heartbeatConn, logs); reads != 2 {
			t.Errorf("gate read %d times, want 2", reads)
		}
	})
}

// ---------------------------------------------------------------------------
// A claim statement in flight across the stop completes (Story 3 scenarios 3 and 4; FR-005).
// ---------------------------------------------------------------------------

func TestClaimGate_StatementInFlightAcrossStop(t *testing.T) {
	for _, viaShutdown := range []bool{false, true} {
		for _, oneRow := range []bool{true, false} {
			name := fmt.Sprintf("%s/%s", stopPathName(viaShutdown), map[bool]string{true: "oneRow", false: "zeroRows"}[oneRow])
			t.Run(name, func(t *testing.T) { statementInFlightAcrossStop(t, viaShutdown, oneRow) })
		}
	}
}

func statementInFlightAcrossStop(t *testing.T, viaShutdown, oneRow bool) {
	t.Helper()
	release, statementRelease := make(chan struct{}), make(chan struct{})
	var releaseOnce, statementOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		statementOnce.Do(func() { close(statementRelease) })
	})
	h := newCommitHarness(t, wiringWebhookPayload, heldReply(release, reply(http.StatusOK, "ok")))
	h.mainConn.respond = func(int) claimResponse {
		resp := claimResponse{hook: func(context.Context) { <-statementRelease }}
		if oneRow {
			resp.row = []driver.Value{"task-1", []byte(wiringWebhookPayload), "lease-token-1", int64(1), "workflow-1"}
		}
		return resp
	}

	cancel, result := h.start(t)
	h.mainConn.waitForStatements(t, 1)
	shutdown := raiseStop(t, h.td, cancel, viaShutdown)
	h.td.logs.waitForMessage(t, msgStopObserved)
	statementOnce.Do(func() { close(statementRelease) })

	if oneRow {
		h.transport.waitForRequests(t, 1)
		h.tickers.waitCreated(t, 1)
		h.tickers.fire()
		h.heartbeatConn.waitForStatements(t, 1)
		releaseOnce.Do(func() { close(release) })
	}
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if err := <-shutdown; err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}
	if n := h.td.drain.calls.Load(); n != 1 {
		t.Errorf("drain timer created %d times, want 1", n)
	}
	if n := len(h.td.drain.ch); n != 0 {
		t.Errorf("drain timer fired %d times, want 0", n)
	}
	for _, s := range h.mainConn.recorded() {
		if s.query != claimStatement {
			t.Errorf("Main pool received %q, want only claimStatement", s.query)
		}
	}

	if !oneRow {
		assertSingleSweepClaim(t, h.td.logs, claimOutcomeNone, "")
		if n := len(h.transport.requests()); n != 0 {
			t.Errorf("%d webhook requests, want 0", n)
		}
		if n := h.tickers.created.n.Load(); n != 0 {
			t.Errorf("%d heartbeat tickers created, want 0", n)
		}
		if n := len(h.heartbeatConn.recorded()); n != 0 {
			t.Errorf("%d Heartbeat pool statements, want 0", n)
		}
		return
	}
	assertSingleSweepClaim(t, h.td.logs, claimOutcomeClaimed, "task-1")
	entries := executionEntries(h.td.logs)
	if len(entries) != 1 || entries[0].attrs["outcome"] != any(string(executionSucceeded)) {
		t.Errorf("execution entries = %+v, want one with outcome %q", entries, executionSucceeded)
	}
	if n := h.heartbeatConn.countStatement(renewalStatement); n != 1 {
		t.Errorf("%d renewals on the Heartbeat pool, want 1", n)
	}
	if got := recordedQueries(h.commitStatements()); !slices.Equal(got, successTransactionStatements) {
		t.Errorf("commit statements %q, want the success transaction", got)
	}
	assertSingleCommitEntry(t, h.td.logs, commitCommitted, task.StateSucceeded)
}

// ---------------------------------------------------------------------------
// Checks before the gate keep their precedence (Story 3 scenario 8; FR-004b).
// ---------------------------------------------------------------------------

func TestClaimGate_ChecksBeforeGateReportFailed(t *testing.T) {
	// validateClaimInput's nil-handle case cannot occur through the Daemon: the gated decorator is a
	// non-nil value, and pools.Main is nil-checked first (the "pools.Main nil" case below).
	background := func(t *testing.T) context.Context {
		t.Helper()
		return t.Context()
	}
	cases := []struct {
		name     string
		breakIt  func(d *Daemon)
		ctx      func(t *testing.T) context.Context
		wantIs   error
		wantText string
		warning  bool
		noLogger bool
	}{
		{"cfg nil", func(d *Daemon) { d.cfg = nil }, background, ErrInvalidDependency, "configuration is nil", true, false},
		{"pools nil", func(d *Daemon) { d.pools = nil }, background, ErrInvalidDependency, "Datastore pools are nil", true, false},
		{
			"pools.Main nil", func(d *Daemon) { d.pools = &db.Pools{Heartbeat: d.pools.Heartbeat} }, background,
			ErrInvalidDependency, "Main pool is nil", true, false,
		},
		{
			"pools.Heartbeat nil", func(d *Daemon) { d.pools = &db.Pools{Main: d.pools.Main} }, background,
			ErrInvalidDependency, "Heartbeat pool is nil", true, false,
		},
		{"logger nil", func(d *Daemon) { d.logger = nil }, background, ErrInvalidDependency, "logger is nil", false, true},
		{
			"heartbeat interval 0", func(d *Daemon) { d.cfg.HeartbeatIntervalSeconds = 0 }, background,
			ErrInvalidDependency, "must be greater than 0", true, false,
		},
		{
			"heartbeat interval too large", func(d *Daemon) { d.cfg.HeartbeatIntervalSeconds, d.cfg.LeaseTTLSeconds = 15, 30 },
			background, ErrInvalidDependency, "must be less than LEASE_TTL_SECONDS / 2", true, false,
		},
		{
			"MAX_TASK_ATTEMPTS 0", func(d *Daemon) { d.cfg.MaxTaskAttempts = 0 }, background,
			ErrInvalidDependency, "MAX_TASK_ATTEMPTS must be greater than 0", true, false,
		},
		{
			"blank identity", func(d *Daemon) { d.workerIdentity = "  " }, background,
			errInvalidClaimInput, "Worker identity is empty", true, false,
		},
		{
			"identity of 256 runes", func(d *Daemon) { d.workerIdentity = strings.Repeat("w", 256) }, background,
			errInvalidClaimInput, "exceeds 255 characters", true, false,
		},
		{
			"Lease TTL 0", func(d *Daemon) { d.cfg.LeaseTTLSeconds = 0 }, background,
			errInvalidClaimInput, "Lease TTL must be greater than 0", true, false,
		},
		{
			"context cancelled", func(*Daemon) {}, func(*testing.T) context.Context { return cancelledContext() },
			context.Canceled, "context canceled", false, false,
		},
		{"context past deadline", func(*Daemon) {}, func(t *testing.T) context.Context {
			t.Helper()
			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Hour))
			t.Cleanup(cancel)
			return ctx
		}, context.DeadlineExceeded, "deadline exceeded", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The outcome and error, through claimWithDaemonDependencies.
			d, mainConn, heartbeatConn, _ := newInitClaimDaemon(t)
			reads := countGateReads(d, d.claimGateIsOpen)
			d.closeClaimGate()
			tc.breakIt(d)
			_, outcome, err := d.claimWithDaemonDependencies(tc.ctx(t))
			if outcome != claimOutcomeFailed || !errors.Is(err, tc.wantIs) || !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("claimWithDaemonDependencies() = %q, %v; want failed, matching %v, containing %q",
					outcome, err, tc.wantIs, tc.wantText)
			}
			if n := reads.Load(); n != 0 {
				t.Errorf("gate read %d times, want 0", n)
			}
			if c := mainConn.counts(); c != (claimFakeCounts{}) {
				t.Errorf("Main counts = %+v, want none", c)
			}
			if c := heartbeatConn.counts(); c != (renewalFakeCounts{}) {
				t.Errorf("Heartbeat counts = %+v, want none", c)
			}
			if tc.noLogger {
				return
			}

			// The log entries, through claimOneTask on a fresh Daemon.
			d, mainConn, heartbeatConn, logs := newInitClaimDaemon(t)
			reads = countGateReads(d, d.claimGateIsOpen)
			d.closeClaimGate()
			tc.breakIt(d)
			d.claimOneTask(tc.ctx(t), triggerSweep)
			assertSingleSweepClaim(t, logs, claimOutcomeFailed, "")
			wantWarnings := 0
			if tc.warning {
				wantWarnings = 1
			}
			if n := logs.countMessage(msgClaimFailed); n != wantWarnings {
				t.Errorf("%d %q warnings, want %d", n, msgClaimFailed, wantWarnings)
			}
			if n := reads.Load(); n != 0 {
				t.Errorf("gate read %d times, want 0", n)
			}
			if c := mainConn.counts(); c != (claimFakeCounts{}) {
				t.Errorf("Main counts = %+v, want none", c)
			}
			if c := heartbeatConn.counts(); c != (renewalFakeCounts{}) {
				t.Errorf("Heartbeat counts = %+v, want none", c)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// A failed rollback at Read B is a failure (FR-004).
// ---------------------------------------------------------------------------

func TestClaimGate_RollbackFailureAtReadB(t *testing.T) {
	pools, mainConn, _ := newClaimFakePools(t)
	mainConn.respond = func(int) claimResponse { return oneClaimRow() }
	mainConn.rollbackErr = errFakeGateRollback
	td := newTestDaemon(t, pools)
	useProductionHandlers(td)
	hold := newGateHold(gateHoldReadB, td.d.claimGateIsOpen)
	td.d.readClaimGate = hold.read

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := startRun(ctx, t, td)
	td.logs.waitForMessage(t, msgLoopStarted)
	td.ticker.fire()
	<-hold.arrived
	cancel()
	td.logs.waitForMessage(t, msgStopObserved)
	close(hold.release)
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}

	assertSingleSweepClaim(t, td.logs, claimOutcomeFailed, "")
	var warnings []recordedEntry
	for _, e := range td.logs.snapshot() {
		if e.msg == msgClaimFailed {
			warnings = append(warnings, e)
		}
	}
	if len(warnings) != 1 || warnings[0].level != slog.LevelWarn {
		t.Fatalf("%q entries = %+v, want exactly one warning", msgClaimFailed, warnings)
	}
	if text, _ := warnings[0].attrs["error"].(string); !strings.Contains(text, "rollback after the claim gate closed") {
		t.Errorf("warning error %q does not name the rollback after the claim gate closed", text)
	}
	if n := len(mainConn.recorded()); n != 0 {
		t.Errorf("%d claim statements, want 0", n)
	}
	if c := mainConn.counts(); c.begins != 1 || c.commits != 0 {
		t.Errorf("Main counts = %+v, want 1 begin and 0 commits", c)
	}
}

// ---------------------------------------------------------------------------
// A nil gate seam reads the real gate (plan D-1, NIL_GATE_SEAM_USES_GATE).
// ---------------------------------------------------------------------------

func TestClaimGate_NilSeamUsesGate(t *testing.T) {
	t.Run("open", func(t *testing.T) {
		d, mainConn, heartbeatConn, logs := newInitClaimDaemon(t)
		d.readClaimGate = nil
		openGateClaim(t, d, mainConn, heartbeatConn, logs)
	})

	t.Run("closed", func(t *testing.T) {
		d, mainConn, heartbeatConn, logs := newInitClaimDaemon(t)
		d.readClaimGate = nil
		mainConn.respond = func(int) claimResponse { return oneClaimRow() }
		d.closeClaimGate()
		d.claimOneTask(t.Context(), triggerSweep)
		assertSingleSweepClaim(t, logs, claimOutcomeStopped, "")
		requireNoWarnings(t, logs)
		if c := mainConn.counts(); c != (claimFakeCounts{}) {
			t.Errorf("Main counts = %+v, want no connection", c)
		}
		if c := heartbeatConn.counts(); c != (renewalFakeCounts{}) {
			t.Errorf("Heartbeat counts = %+v, want none", c)
		}
	})
}
