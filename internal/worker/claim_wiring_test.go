package worker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"unicode/utf8"

	"cronos/internal/db"
	"cronos/internal/task"
)

// ---------------------------------------------------------------------------
// TC-91: the Daemon claim attempt (wiring, logs, secrets, uninitialised, recovery).
// TC-90: per-Daemon Worker identity.
// ---------------------------------------------------------------------------

const (
	msgClaimAttempt = "worker claim attempt"
	msgClaimFailed  = "worker claim failed"
	testClaimTaskID = "6f1c1a52-6a7f-4d3e-9a61-0a5f3b1c2d4e"
)

var (
	errFakeClaim       = errors.New("fake: claim statement failed")
	errFakeClaimCommit = errors.New("fake: commit failed")
)

// newInitClaimDaemon returns a production New() Daemon passed through Init with validConfig and
// claim-fake pools, with a recording logger.
func newInitClaimDaemon(t *testing.T) (d *Daemon, mainConn *claimFakeConnector, heartbeatConn *renewalFakeConnector, logs *logStore) {
	t.Helper()
	mainConn, heartbeatConn = newClaimFakeConnector(), newRenewalFakeConnector()
	heartbeatDB := sql.OpenDB(heartbeatConn)
	t.Cleanup(func() {
		if err := heartbeatDB.Close(); err != nil {
			t.Errorf("close fake pool: %v", err)
		}
	})
	pools := &db.Pools{Main: newClaimFakeDB(t, mainConn), Heartbeat: heartbeatDB}
	logger, logs := newRecordingLogger()
	d = New()
	if err := d.Init(validConfig(), pools, logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return d, mainConn, heartbeatConn, logs
}

// newClaimTestDaemon is newTestDaemon on claim-fake pools with the production handlers restored.
func newClaimTestDaemon(t *testing.T) (td *testDaemon, mainConn *claimFakeConnector) {
	t.Helper()
	pools, mainConn, _ := newClaimFakePools(t)
	td = newTestDaemon(t, pools)
	useProductionHandlers(td)
	return td, mainConn
}

// entriesAtOrAbove returns the entries at level min or above.
func entriesAtOrAbove(logs *logStore, minLevel slog.Level) []recordedEntry {
	var out []recordedEntry
	for _, e := range logs.snapshot() {
		if e.level >= minLevel {
			out = append(out, e)
		}
	}
	return out
}

// waitForClaimOutcome blocks until n claim-attempt entries with the given outcome are recorded.
func waitForClaimOutcome(t *testing.T, logs *logStore, outcome claimOutcome, n int) {
	t.Helper()
	logs.waitUntil(t, func(entries []recordedEntry) bool {
		count := 0
		for _, e := range entries {
			if e.msg == msgClaimAttempt && e.attrs["outcome"] == any(string(outcome)) {
				count++
			}
		}
		return count >= n
	})
}

func TestClaimAttempt_WakeAndSweepClaimWithDaemonIdentity(t *testing.T) {
	d, mainConn, heartbeatConn, _ := newInitClaimDaemon(t)
	d.onWake(context.Background())
	if n := len(mainConn.recorded()); n != 1 {
		t.Fatalf("after wake: %d claim statements, want 1", n)
	}
	d.onSweep(context.Background())
	stmts := mainConn.recorded()
	if len(stmts) != 2 {
		t.Fatalf("after sweep: %d claim statements, want 2", len(stmts))
	}
	for i, s := range stmts {
		if s.query != claimStatement || len(s.args) != 3 {
			t.Fatalf("statement %d = %+v, want claimStatement with 3 args", i, s)
		}
		token, _ := s.args[1].(string)
		if s.args[0] != any(d.workerIdentity) || !v4UUIDPattern.MatchString(token) || s.args[2] != any(30) {
			t.Errorf("statement %d args = %#v, want [%q, <v4 token>, 30]", i, s.args, d.workerIdentity)
		}
	}
	if c := heartbeatConn.counts(); c.connects != 0 {
		t.Errorf("Heartbeat connects = %d, want 0", c.connects)
	}
}

// assertNoOpCommitEntry requires e to be the FR-013 entry of a committed no-op Success for taskID on
// workflowID at attempt 1.
func assertNoOpCommitEntry(t *testing.T, e recordedEntry, taskID, workflowID string) {
	t.Helper()
	want := []slog.Attr{
		slog.String("task_id", taskID),
		slog.String("workflow_id", workflowID),
		slog.Int("attempt_count", 1),
		slog.String("outcome", string(commitCommitted)),
		slog.String("state", string(task.StateSucceeded)),
	}
	if e.level != slog.LevelDebug || e.msg != msgTaskCommit || !slogAttrsEqual(e.ordered, want) {
		t.Errorf("commit entry = %s %q %v, want DEBUG %q %v", e.level, e.msg, e.ordered, msgTaskCommit, want)
	}
}

func TestClaimAttempt_LogEntriesPerOutcome(t *testing.T) {
	cases := []struct {
		outcome claimOutcome
		respond func(int) claimResponse
	}{
		{claimOutcomeClaimed, func(int) claimResponse {
			return claimResponse{row: []driver.Value{testClaimTaskID, []byte(`{}`), "0b7d5e2c-3f41-4a8b-b9c0-1d2e3f4a5b6c", int64(1), "5d0c3b9a-2e14-4f6a-8b7c-9d0e1f2a3b4c"}}
		}},
		{claimOutcomeNone, nil},
		{claimOutcomeFailed, func(int) claimResponse { return claimResponse{err: errFakeClaim} }},
	}
	for _, tc := range cases {
		for _, source := range []triggerSource{triggerWake, triggerSweep} {
			t.Run(string(tc.outcome)+"/"+string(source), func(t *testing.T) {
				d, mainConn, _, logs := newInitClaimDaemon(t)
				mainConn.respond = tc.respond
				d.attemptClaim(context.Background(), source)

				entries := logs.snapshot()
				wantEntries := map[claimOutcome]int{claimOutcomeNone: 1, claimOutcomeFailed: 2, claimOutcomeClaimed: 3}[tc.outcome]
				if len(entries) != wantEntries {
					t.Fatalf("got %d entries, want %d: %+v", len(entries), wantEntries, entries)
				}
				if tc.outcome == claimOutcomeFailed {
					w := entries[0]
					errText, _ := w.attrs["error"].(string)
					if w.level != slog.LevelWarn || w.msg != msgClaimFailed || len(w.attrs) != 2 ||
						w.attrs["source"] != any(string(source)) || !strings.Contains(errText, errFakeClaim.Error()) {
						t.Errorf("warning = %+v, want WARN %q with source and error", w, msgClaimFailed)
					}
				}
				e := entries[len(entries)-1]
				if tc.outcome == claimOutcomeClaimed {
					e = entries[0]
					assertNoOpExecutionEntry(t, entries[1], testClaimTaskID, "5d0c3b9a-2e14-4f6a-8b7c-9d0e1f2a3b4c")
					assertNoOpCommitEntry(t, entries[2], testClaimTaskID, "5d0c3b9a-2e14-4f6a-8b7c-9d0e1f2a3b4c")
				}
				wantAttrs := map[string]any{"source": string(source), "outcome": string(tc.outcome)}
				if tc.outcome == claimOutcomeClaimed {
					wantAttrs["task_id"] = testClaimTaskID
				}
				if e.level != slog.LevelDebug || e.msg != msgClaimAttempt || fmt.Sprint(e.attrs) != fmt.Sprint(wantAttrs) {
					t.Errorf("entry = %s %q %v, want DEBUG %q %v", e.level, e.msg, e.attrs, msgClaimAttempt, wantAttrs)
				}
				for _, a := range entriesAtOrAbove(logs, slog.LevelInfo) {
					if a.msg != msgClaimFailed || tc.outcome != claimOutcomeFailed {
						t.Errorf("unexpected entry at %s: %q", a.level, a.msg)
					}
				}
			})
		}
	}
}

func TestClaimAttempt_OwnCancellationWritesNoWarning(t *testing.T) {
	td, mainConn := newClaimTestDaemon(t)
	mainConn.respond = func(int) claimResponse {
		return claimResponse{hook: func(ctx context.Context) { <-ctx.Done() }}
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	td.ticker.fire()
	mainConn.waitForStatements(t, 1)
	cancel()
	<-td.drain.created
	td.drain.fire()
	assertDeadlineError(t, <-result)

	if n := td.logs.countMessage(msgClaimFailed); n != 0 {
		t.Errorf("%d %q entries on own cancellation, want 0", n, msgClaimFailed)
	}
	var attempts []recordedEntry
	for _, e := range td.logs.snapshot() {
		if e.msg == msgClaimAttempt {
			attempts = append(attempts, e)
		}
	}
	if len(attempts) != 1 || attempts[0].attrs["outcome"] != any("failed") || attempts[0].attrs["source"] != any("sweep") {
		t.Errorf("claim attempt entries = %+v, want one with source=sweep outcome=failed", attempts)
	}
}

func TestClaimAttempt_BeforeInit(t *testing.T) {
	type fixture struct {
		d                       *Daemon
		mainConn, heartbeatConn *claimFakeConnector
		logs                    *logStore
	}
	newFixture := func(t *testing.T) fixture {
		t.Helper()
		pools, mainConn, heartbeatConn := newClaimFakePools(t)
		logger, logs := newRecordingLogger()
		d := New()
		d.cfg, d.pools, d.logger = validConfig(), pools, logger
		return fixture{d, mainConn, heartbeatConn, logs}
	}
	assertNoConnects := func(t *testing.T, f fixture) {
		t.Helper()
		if m, h := f.mainConn.counts().connects, f.heartbeatConn.counts().connects; m != 0 || h != 0 {
			t.Errorf("connects main=%d heartbeat=%d, want 0 and 0", m, h)
		}
	}
	assertFailedEntries := func(t *testing.T, logs *logStore, wantWarning string) {
		t.Helper()
		entries := logs.snapshot()
		want := 1
		if wantWarning != "" {
			want = 2
		}
		if len(entries) != want {
			t.Fatalf("got %d entries, want %d: %+v", len(entries), want, entries)
		}
		if wantWarning != "" {
			errText, _ := entries[0].attrs["error"].(string)
			if entries[0].level != slog.LevelWarn || entries[0].msg != msgClaimFailed || !strings.Contains(errText, wantWarning) {
				t.Errorf("warning = %+v, want WARN %q naming %q", entries[0], msgClaimFailed, wantWarning)
			}
		}
		last := entries[len(entries)-1]
		if last.level != slog.LevelDebug || last.msg != msgClaimAttempt || last.attrs["outcome"] != any("failed") {
			t.Errorf("entry = %+v, want DEBUG %q outcome=failed", last, msgClaimAttempt)
		}
	}

	missing := []struct {
		name  string
		unset func(d *Daemon)
		want  string
	}{
		{"cfg nil", func(d *Daemon) { d.cfg = nil }, "configuration is nil"},
		{"pools nil", func(d *Daemon) { d.pools = nil }, "Datastore pools are nil"},
		{"Main nil", func(d *Daemon) { d.pools = &db.Pools{Heartbeat: d.pools.Heartbeat} }, "Main pool is nil"},
		{"Heartbeat nil", func(d *Daemon) { d.pools = &db.Pools{Main: d.pools.Main} }, "Heartbeat pool is nil"},
	}
	for _, tc := range missing {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			tc.unset(f.d)
			f.d.attemptClaim(context.Background(), triggerSweep)
			assertFailedEntries(t, f.logs, tc.want)
			assertNoConnects(t, f)
		})
	}

	t.Run("cancelled attempt context", func(t *testing.T) {
		f := newFixture(t)
		f.d.pools = nil
		ctx := cancelledContext()
		_, outcome, err := f.d.claimWithDaemonDependencies(ctx)
		if outcome != claimOutcomeFailed || !errors.Is(err, ErrInvalidDependency) || !errors.Is(err, context.Canceled) {
			t.Fatalf("claimWithDaemonDependencies() = (%q, %v), want failed matching ErrInvalidDependency and context.Canceled", outcome, err)
		}
		f.d.attemptClaim(ctx, triggerWake)
		assertFailedEntries(t, f.logs, "")
		assertNoConnects(t, f)
	})

	t.Run("no logger", func(t *testing.T) {
		f := newFixture(t)
		f.d.logger = nil
		f.d.attemptClaim(context.Background(), triggerSweep)
		if n := len(f.logs.snapshot()); n != 0 {
			t.Errorf("%d entries written without a logger, want 0", n)
		}
		assertNoConnects(t, f)
	})

	t.Run("no DATABASE_URL", func(t *testing.T) {
		f := newFixture(t)
		f.d.cfg.DatabaseURL = "  "
		f.d.pools = nil
		f.d.attemptClaim(context.Background(), triggerSweep)
		assertFailedEntries(t, f.logs, "Datastore pools are nil")
		if got, want := f.logs.snapshot()[0].attrs["error"], "worker: invalid dependency: claim attempt: Datastore pools are nil"; got != any(want) {
			t.Errorf("warning error = %q, want %q", got, want)
		}
	})
}

func TestClaimAttempt_LogsNeverRevealSecrets(t *testing.T) {
	cases := []struct {
		name       string
		connString string
		forms      []string
	}{
		{"plain password", sentinelURL, []string{sentinelURL, sentinelPassword}},
		{"escaped password", escapedSentinelURL, []string{
			escapedSentinelURL, escapedSentinelPassword,
			"s3nt%20inel%40Pa55", "s3nt+inel%40Pa55", "s3nt%20inel@Pa55",
		}},
	}
	assertNoLeak := func(t *testing.T, logs *logStore, forms []string) {
		t.Helper()
		for _, e := range logs.snapshot() {
			texts := []string{e.msg}
			for _, v := range e.attrs {
				texts = append(texts, fmt.Sprint(v))
			}
			for _, text := range texts {
				for _, form := range forms {
					if strings.Contains(text, form) {
						t.Errorf("entry %q leaks %q in %q", e.msg, form, text)
					}
				}
			}
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leak := strings.Join(tc.forms, " | ")
			d, mainConn, _, logs := newInitClaimDaemon(t)
			d.cfg.DatabaseURL = tc.connString
			mainConn.respond = func(call int) claimResponse {
				if call == 1 {
					return claimResponse{err: fmt.Errorf("%w: %s", errFakeClaim, leak)}
				}
				return claimResponse{}
			}
			d.attemptClaim(context.Background(), triggerWake)
			mainConn.mu.Lock()
			mainConn.commitErr = fmt.Errorf("%w: %s", errFakeClaimCommit, leak)
			mainConn.mu.Unlock()
			d.attemptClaim(context.Background(), triggerSweep)

			if n := logs.countMessage(msgClaimFailed); n != 2 {
				t.Fatalf("%d %q entries, want 2", n, msgClaimFailed)
			}
			assertNoLeak(t, logs, tc.forms)
			for _, e := range logs.snapshot() {
				if e.msg == msgClaimFailed {
					if s, _ := e.attrs["error"].(string); !strings.Contains(s, "[REDACTED]") {
						t.Errorf("warning error %q lacks [REDACTED]", s)
					}
				}
			}
		})
	}

	t.Run("claimed payload and Lease token", func(t *testing.T) {
		const payload = `{"secret":"pAyL0aD-d1st1nct"}`
		const token = "9e8d7c6b-5a49-4382-a716-151413121110"
		d, mainConn, _, logs := newInitClaimDaemon(t)
		mainConn.respond = func(int) claimResponse {
			return claimResponse{row: []driver.Value{testClaimTaskID, []byte(payload), token, int64(1), "5d0c3b9a-2e14-4f6a-8b7c-9d0e1f2a3b4c"}}
		}
		d.attemptClaim(context.Background(), triggerWake)
		waitForClaimOutcome(t, logs, claimOutcomeClaimed, 1)
		assertNoLeak(t, logs, []string{payload, "pAyL0aD-d1st1nct", token})
	})
}

func TestClaimAttempt_FailureDoesNotEndRun(t *testing.T) {
	td, mainConn := newClaimTestDaemon(t)
	mainConn.respond = func(call int) claimResponse {
		if call == 1 {
			return claimResponse{err: errFakeClaim}
		}
		return claimResponse{}
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	td.ticker.fire()
	waitForClaimOutcome(t, td.logs, claimOutcomeFailed, 1)
	assertRunning(t, result)
	td.ticker.fire()
	waitForClaimOutcome(t, td.logs, claimOutcomeNone, 1)
	stopAndRequireNil(t, cancel, result)
}

func TestDaemonNew_DistinctStableWorkerIdentity(t *testing.T) {
	d1, main1, _, _ := newInitClaimDaemon(t)
	d2, main2, _, _ := newInitClaimDaemon(t)
	for _, d := range []*Daemon{d1, d2} {
		if d.workerIdentity == "" || utf8.RuneCountInString(d.workerIdentity) > maxWorkerIdentityLength {
			t.Fatalf("workerIdentity %q, want non-empty and at most %d runes", d.workerIdentity, maxWorkerIdentityLength)
		}
	}
	if d1.workerIdentity == d2.workerIdentity {
		t.Fatalf("two Daemons share workerIdentity %q", d1.workerIdentity)
	}
	for _, pair := range []struct {
		d    *Daemon
		conn *claimFakeConnector
	}{{d1, main1}, {d2, main2}} {
		pair.d.attemptClaim(context.Background(), triggerWake)
		pair.d.attemptClaim(context.Background(), triggerSweep)
		stmts := pair.conn.recorded()
		if len(stmts) != 2 {
			t.Fatalf("%d claim statements, want 2", len(stmts))
		}
		for i, s := range stmts {
			if s.args[0] != any(pair.d.workerIdentity) {
				t.Errorf("statement %d identity %v, want %q", i, s.args[0], pair.d.workerIdentity)
			}
		}
	}
}
