package worker

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// TC-97: the Daemon starts, awaits and drains a heartbeat for every claimed Task.
// TC-98: the claim attempt rejects an invalid heartbeat interval without Init.
// ---------------------------------------------------------------------------

// wiringHarness is newTestDaemon on heartbeat fake pools with the production claim attempt, fake
// heartbeat tickers, fake renewal bounds and a stepRecorder, all set before Run.
type wiringHarness struct {
	td            *testDaemon
	mainConn      *claimFakeConnector
	heartbeatConn *renewalFakeConnector
	tickers       *fakeRetryTimers
	bounds        *fakeRenewalBounds
	step          *stepRecorder
}

func newWiringHarnessOn(t *testing.T, pools *db.Pools, mainConn *claimFakeConnector, heartbeatConn *renewalFakeConnector) *wiringHarness {
	t.Helper()
	td := newTestDaemon(t, pools)
	useProductionHandlers(td)
	h := &wiringHarness{
		td: td, mainConn: mainConn, heartbeatConn: heartbeatConn,
		tickers: newFakeRetryTimers(), bounds: newFakeRenewalBounds(), step: newStepRecorder(true),
	}
	td.d.newHeartbeatTicker = h.tickers.factory
	td.d.withRenewalBound = h.bounds.withBound
	td.d.handleClaimedTask = h.step.step
	return h
}

func newWiringHarness(t *testing.T) *wiringHarness {
	t.Helper()
	pools, mainConn, heartbeatConn := newHeartbeatFakePools(t)
	return newWiringHarnessOn(t, pools, mainConn, heartbeatConn)
}

// start runs the Daemon, fires one sweep and returns the root cancel and Run's result.
func (h *wiringHarness) start(t *testing.T) (cancel context.CancelFunc, result <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	result = startRun(ctx, t, h.td)
	waitLoopRunning(t, h.td)
	h.td.ticker.fire()
	return cancel, result
}

// startClaimed is start, then waits until the step has entered and the heartbeat ticker exists.
func (h *wiringHarness) startClaimed(t *testing.T) (cancel context.CancelFunc, result <-chan error) {
	t.Helper()
	cancel, result = h.start(t)
	<-h.step.entered
	h.tickers.waitCreated(t, 1)
	return cancel, result
}

// tick fires the heartbeat ticker and waits until renewal k has been sent.
func (h *wiringHarness) tick(t *testing.T, k int) {
	t.Helper()
	h.tickers.waitCreated(t, 1)
	h.tickers.fire()
	h.heartbeatConn.waitForStatements(t, k)
}

// tickInFlight puts renewal k inside the driver, blocked until its context ends.
func (h *wiringHarness) tickInFlight(t *testing.T, k int) {
	t.Helper()
	answerRenewal(h.heartbeatConn, k, renewalResponse{hook: func(ctx context.Context) { <-ctx.Done() }})
	h.tickers.waitCreated(t, 1)
	h.tickers.fire()
	h.bounds.waitCreated(t, int64(k))
	h.heartbeatConn.waitForStatements(t, k)
}

func (h *wiringHarness) heartbeatWarnings() int {
	return h.td.logs.countMessage(msgLeaseLost) + h.td.logs.countMessage(msgHeartbeatFailed)
}

// assertPoolDiscipline requires Main to have received only claims and Heartbeat only renewals.
func (h *wiringHarness) assertPoolDiscipline(t *testing.T) {
	t.Helper()
	for _, s := range h.mainConn.recorded() {
		if s.query != claimStatement {
			t.Errorf("Main pool received %q, want only claimStatement", s.query)
		}
	}
	for _, s := range h.heartbeatConn.recorded() {
		if s.query != renewalStatement {
			t.Errorf("Heartbeat pool received %q, want only renewalStatement", s.query)
		}
	}
}

// assertPoolDisciplineWithCommit requires Main to have received only claims, and Heartbeat only
// renewals followed by exactly stmts in that order, with every renewal before the first commit
// statement (FR-009, FR-010).
func (h *wiringHarness) assertPoolDisciplineWithCommit(t *testing.T, stmts ...string) {
	t.Helper()
	for _, s := range h.mainConn.recorded() {
		if s.query != claimStatement {
			t.Errorf("Main pool received %q, want only claimStatement", s.query)
		}
	}
	var commits []string
	for _, s := range h.heartbeatConn.recorded() {
		switch {
		case s.query == renewalStatement && len(commits) > 0:
			t.Errorf("Heartbeat pool received a renewal after commit statement %q", commits[len(commits)-1])
		case s.query == renewalStatement:
		default:
			commits = append(commits, s.query)
		}
	}
	if !reflect.DeepEqual(commits, stmts) && (len(commits) != 0 || len(stmts) != 0) {
		t.Errorf("Heartbeat pool commit statements %q, want %q", commits, stmts)
	}
}

// wrapAttempt replaces attemptClaim with the production claimOneTask plus a signal when it returns.
func (h *wiringHarness) wrapAttempt() <-chan struct{} {
	attemptReturned := make(chan struct{})
	d := h.td.d
	d.attemptClaim = func(ctx context.Context, s triggerSource) {
		d.claimOneTask(ctx, s)
		close(attemptReturned)
	}
	return attemptReturned
}

// awaitClaimOutcome blocks until a claim-attempt entry with the given outcome is recorded.
func awaitClaimOutcome(t *testing.T, logs *logStore, outcome claimOutcome) {
	t.Helper()
	logs.waitUntil(t, func(entries []recordedEntry) bool {
		for _, e := range entries {
			if e.msg == msgClaimAttempt && e.attrs["outcome"] == any(string(outcome)) {
				return true
			}
		}
		return false
	})
}

var wiringClaimedTask = claimedTask{id: "task-1", payload: []byte(`{"k":"v"}`), leaseToken: "lease-token-1", attemptCount: 1, workflowID: "workflow-1"}

func TestHeartbeatWiring_ClaimedTaskStartsOneHeartbeat(t *testing.T) {
	h := newWiringHarness(t)
	var tickersAtLog atomic.Int64
	tickersAtLog.Store(-1)
	h.td.logs.onMessage(msgClaimAttempt, func() { tickersAtLog.Store(h.tickers.created.Load()) })
	cancel, result := h.startClaimed(t)
	if n := h.step.calls.Load(); n != 1 {
		t.Errorf("step called %d times, want 1", n)
	}
	if !reflect.DeepEqual(h.step.task, wiringClaimedTask) {
		t.Errorf("step task = %+v, want %+v", h.step.task, wiringClaimedTask)
	}
	if err := h.step.ctxErr(); err != nil {
		t.Errorf("step context ended: %v", err)
	}
	if n := h.tickers.created.Load(); n != 1 {
		t.Errorf("%d heartbeat tickers, want 1", n)
	}
	if n := tickersAtLog.Load(); n != 0 {
		t.Errorf("%d heartbeat tickers existed when the claim attempt was logged, want 0", n)
	}
	awaitClaimOutcome(t, h.td.logs, claimOutcomeClaimed)
	close(h.step.release)
	stopAndRequireNil(t, cancel, result)
	h.assertPoolDiscipline(t)
}

func TestHeartbeatWiring_NoTaskOrFailureStartsNone(t *testing.T) {
	tests := []struct {
		name    string
		resp    claimResponse
		outcome claimOutcome
	}{
		{"none", claimResponse{}, claimOutcomeNone},
		{"failed", claimResponse{err: errFakeClaim}, claimOutcomeFailed},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newWiringHarness(t)
			h.mainConn.respond = func(int) claimResponse { return tc.resp }
			cancel, result := h.start(t)
			awaitClaimOutcome(t, h.td.logs, tc.outcome)
			stopAndRequireNil(t, cancel, result)
			if n := h.tickers.created.Load(); n != 0 {
				t.Errorf("%d heartbeat tickers, want 0", n)
			}
			if n := h.bounds.count(); n != 0 {
				t.Errorf("%d renewal bounds, want 0", n)
			}
			if n := h.step.calls.Load(); n != 0 {
				t.Errorf("step called %d times, want 0", n)
			}
			if n := h.heartbeatConn.counts().connects; n != 0 {
				t.Errorf("Heartbeat pool connects = %d, want 0", n)
			}
			h.assertPoolDiscipline(t)
		})
	}
}

func TestHeartbeatWiring_AttemptWaitsForHeartbeat(t *testing.T) {
	h := newWiringHarness(t)
	attemptReturned := h.wrapAttempt()
	cancel, result := h.startClaimed(t)
	h.tickInFlight(t, 1)
	close(h.step.release)
	<-attemptReturned
	if !h.tickers.allStopped() {
		t.Error("heartbeat ticker still running when the attempt returned")
	}
	if !h.bounds.allReleased() {
		t.Error("renewal bound not released when the attempt returned")
	}
	assertNeitherCause(t, h.step.ctxCause())
	if n := h.heartbeatWarnings(); n != 0 {
		t.Errorf("%d heartbeat warnings, want 0", n)
	}
	stopAndRequireNil(t, cancel, result)
	h.assertPoolDiscipline(t)
}

func TestHeartbeatWiring_ProductionStepNeverRenews(t *testing.T) {
	h := newWiringHarness(t)
	h.td.d.handleClaimedTask = h.td.d.executeClaimedTask // the production step, as New wires it
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	<-attemptReturned
	awaitClaimOutcome(t, h.td.logs, claimOutcomeClaimed)
	if n := h.tickers.created.Load(); n != 1 || !h.tickers.allStopped() {
		t.Errorf("%d heartbeat tickers (all stopped: %v), want 1 stopped", n, h.tickers.allStopped())
	}
	if c, renewals := h.heartbeatConn.counts().connects, h.heartbeatConn.countStatement(renewalStatement); c != 1 || renewals != 0 {
		t.Errorf("Heartbeat pool connects = %d, renewals = %d; want 1 and 0", c, renewals)
	}
	if n := h.heartbeatWarnings(); n != 0 {
		t.Errorf("%d heartbeat warnings, want 0", n)
	}
	var executions []recordedEntry
	for _, e := range h.td.logs.snapshot() {
		if e.msg == msgTaskExecutionFailed {
			executions = append(executions, e)
		}
	}
	if len(executions) != 1 || executions[0].level != slog.LevelWarn ||
		executions[0].attrs["outcome"] != any("permanent_failure") || executions[0].attrs["tries"] != any(int64(0)) {
		t.Errorf("execution entries = %+v, want one WARN with outcome permanent_failure and tries 0", executions)
	}
	for _, e := range executions {
		for _, v := range e.attrs {
			if s := fmt.Sprint(v); strings.Contains(s, `{"k":"v"}`) || strings.Contains(s, `"k"`) {
				t.Errorf("execution entry attribute %q contains payload text", s)
			}
		}
	}
	stopAndRequireNil(t, cancel, result)
	h.assertPoolDisciplineWithCommit(t, retryCommitStatement, notifyEligibleStatement)
	if c := h.heartbeatConn.counts(); c.begins != 1 || c.commits != 1 || c.rollbacks != 0 {
		t.Errorf("Heartbeat pool begins/commits/rollbacks = %d/%d/%d, want 1/1/0", c.begins, c.commits, c.rollbacks)
	}
}

func TestHeartbeatWiring_ProductionRenewalBound(t *testing.T) {
	h := newWiringHarness(t)
	h.td.d.withRenewalBound = New().withRenewalBound // the production bound, not the fake
	type deadline struct {
		ok        bool
		remaining time.Duration
	}
	seen := make(chan deadline, 1)
	answerRenewal(h.heartbeatConn, 1, renewalResponse{rowsAffected: 1, hook: func(ctx context.Context) {
		dl, ok := ctx.Deadline()
		seen <- deadline{ok: ok, remaining: time.Until(dl)}
	}})
	cancel, result := h.startClaimed(t)
	h.tick(t, 1)
	got := <-seen
	if !got.ok || got.remaining <= 9*time.Second || got.remaining > 10*time.Second {
		t.Errorf("renewal deadline ok=%v remaining=%s, want a deadline within (9s, 10s]", got.ok, got.remaining)
	}
	close(h.step.release)
	stopAndRequireNil(t, cancel, result)
	if !h.tickers.allStopped() {
		t.Error("heartbeat ticker not stopped")
	}
}

// Ending kinds for TestHeartbeatWiring_EndingTrials, chosen by i % 4.
const (
	endingStepReturn = iota
	endingDrainBound
	endingLeaseLost
	endingFailure
)

func TestHeartbeatWiring_EndingTrials(t *testing.T) {
	const trials = 1000
	for i := range trials {
		runEndingTrial(t, i)
		if t.Failed() {
			t.Fatalf("trial %d failed", i)
		}
	}
}

// runEndingTrial runs one SC-005 trial with its own pools, fakes and Daemon, closing the pools when
// it returns so only one trial's pools are open at a time.
func runEndingTrial(t *testing.T, i int) {
	t.Helper()
	pools, mainConn, heartbeatConn, closePools := openHeartbeatFakePools()
	defer closePools()
	h := newWiringHarnessOn(t, pools, mainConn, heartbeatConn)
	cancel, result := h.startClaimed(t)
	defer cancel()

	ending := i % 4
	runErr := h.endTrial(t, i, ending, cancel, result)
	if ending == endingDrainBound {
		if !errors.Is(runErr, ErrShutdownDeadlineExceeded) {
			t.Errorf("trial %d: Run() = %v, want the deadline error", i, runErr)
		}
	} else if runErr != nil {
		t.Errorf("trial %d: Run() = %v, want nil", i, runErr)
	}
	if n := h.td.d.liveGoroutines.Load(); n != 0 {
		t.Errorf("trial %d: liveGoroutines = %d, want 0", i, n)
	}
	if !h.tickers.allStopped() {
		t.Errorf("trial %d: heartbeat ticker not stopped", i)
	}
	if !h.bounds.allReleased() {
		t.Errorf("trial %d: renewal bound not released", i)
	}
	h.assertTrialCause(t, i, ending)
}

// endTrial ends trial i's claimed Task the way ending selects, stops Run and returns its result.
// The two renewal endings first fire (i/4)%3 successful ticks; every second failure trial expires
// the bound instead of answering with an error.
func (h *wiringHarness) endTrial(t *testing.T, i, ending int, cancel context.CancelFunc, result <-chan error) error {
	t.Helper()
	switch ending {
	case endingStepReturn:
		close(h.step.release)
	case endingDrainBound:
		cancel()
		<-h.td.drain.created
		h.td.drain.fire()
		return <-result
	default:
		ok := (i / 4) % 3
		for k := 1; k <= ok; k++ {
			h.tick(t, k)
		}
		last := ok + 1
		msg := msgHeartbeatFailed
		switch {
		case ending == endingLeaseLost:
			msg = msgLeaseLost
			answerRenewal(h.heartbeatConn, last, renewalResponse{rowsAffected: 0})
			h.tickers.fire()
		case (i/4)%2 == 1:
			h.tickInFlight(t, last)
			h.bounds.expire(last - 1)
		default:
			answerRenewal(h.heartbeatConn, last, renewalResponse{err: errFakeRenewal})
			h.tickers.fire()
		}
		h.td.logs.waitForMessage(t, msg)
		<-h.step.exited
	}
	cancel()
	return <-result
}

// assertTrialCause checks the step's context cause and the heartbeat warnings for the ending.
func (h *wiringHarness) assertTrialCause(t *testing.T, i, ending int) {
	t.Helper()
	cause := h.step.ctxCause()
	lost, failed := h.td.logs.countMessage(msgLeaseLost), h.td.logs.countMessage(msgHeartbeatFailed)
	switch ending {
	case endingLeaseLost:
		if !errors.Is(cause, errLeaseLost) || errors.Is(cause, errHeartbeatFailed) || lost != 1 || failed != 0 {
			t.Errorf("trial %d: cause %v, warnings lost=%d failed=%d; want errLeaseLost, 1 and 0", i, cause, lost, failed)
		}
	case endingFailure:
		if !errors.Is(cause, errHeartbeatFailed) || errors.Is(cause, errLeaseLost) || lost != 0 || failed != 1 {
			t.Errorf("trial %d: cause %v, warnings lost=%d failed=%d; want errHeartbeatFailed, 0 and 1", i, cause, lost, failed)
		}
	default:
		if errors.Is(cause, errLeaseLost) || errors.Is(cause, errHeartbeatFailed) || lost+failed != 0 {
			t.Errorf("trial %d: cause %v, %d heartbeat warnings; want neither sentinel and 0", i, cause, lost+failed)
		}
	}
}

func TestHeartbeatWiring_ContextSurvivesRootCancel(t *testing.T) {
	h := newWiringHarness(t)
	cancel, result := h.startClaimed(t)
	cancel()
	<-h.td.drain.created
	if err := h.step.ctxErr(); err != nil {
		t.Fatalf("step context ended on root cancellation: %v", err)
	}
	h.tick(t, 1)
	h.tick(t, 2)
	if err := h.step.ctxErr(); err != nil {
		t.Fatalf("step context ended during the drain: %v", err)
	}
	if n := len(h.heartbeatConn.recorded()); n != 2 {
		t.Errorf("%d renewals after root cancellation, want 2", n)
	}
	h.td.drain.fire()
	assertDeadlineError(t, <-result)
	h.assertPoolDiscipline(t)
}

func TestHeartbeatWiring_DrainBoundCancelsHeartbeat(t *testing.T) {
	h := newWiringHarness(t)
	cancel, result := h.startClaimed(t)
	cancel()
	<-h.td.drain.created
	h.td.drain.fire()
	assertDeadlineError(t, <-result)
	if !h.step.cancelled.Load() {
		t.Error("step context not cancelled by the drain bound")
	}
	assertNeitherCause(t, h.step.ctxCause())
	if !h.tickers.allStopped() || !h.bounds.allReleased() {
		t.Errorf("ticker stopped %v, bounds released %v; want both", h.tickers.allStopped(), h.bounds.allReleased())
	}
	if n := h.heartbeatWarnings(); n != 0 {
		t.Errorf("%d heartbeat warnings, want 0", n)
	}
	if n := h.td.d.liveGoroutines.Load(); n != 0 {
		t.Errorf("liveGoroutines = %d, want 0", n)
	}
}

func TestHeartbeatWiring_ReleasedDuringDrain(t *testing.T) {
	h := newWiringHarness(t)
	cancel, result := h.startClaimed(t)
	cancel()
	<-h.td.drain.created
	h.tick(t, 1)
	close(h.step.release)
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if h.step.cancelled.Load() {
		t.Error("step context was cancelled although the step returned within the drain bound")
	}
	assertNeitherCause(t, h.step.ctxCause())
	if n := h.heartbeatWarnings(); n != 0 {
		t.Errorf("%d heartbeat warnings, want 0", n)
	}
}

func TestHeartbeatWiring_LogEntries(t *testing.T) {
	heartbeatEntries := func(logs *logStore) []recordedEntry {
		var out []recordedEntry
		for _, e := range logs.snapshot() {
			if e.msg == msgLeaseLost || e.msg == msgHeartbeatFailed {
				out = append(out, e)
			}
		}
		return out
	}
	assertOneClaimEntry := func(t *testing.T, logs *logStore) {
		t.Helper()
		if n := logs.countMessage(msgClaimAttempt); n != 1 {
			t.Errorf("%d %q entries, want 1", n, msgClaimAttempt)
		}
	}

	t.Run("successful renewal", func(t *testing.T) {
		h := newWiringHarness(t)
		cancel, result := h.startClaimed(t)
		awaitClaimOutcome(t, h.td.logs, claimOutcomeClaimed)
		before := len(h.td.logs.snapshot())
		h.tick(t, 1)
		h.tick(t, 2) // renewal 1 has finished once renewal 2 is sent.
		if after := h.td.logs.snapshot(); len(after) != before {
			t.Errorf("successful renewals wrote %d entries: %+v", len(after)-before, after[before:])
		}
		close(h.step.release)
		stopAndRequireNil(t, cancel, result)
		assertOneClaimEntry(t, h.td.logs)
	})

	for _, tc := range []struct {
		name  string
		resp  renewalResponse
		msg   string
		attrs map[string]any
	}{
		{"lease lost", renewalResponse{rowsAffected: 0}, msgLeaseLost, map[string]any{"task_id": "task-1", "workflow_id": "workflow-1"}},
		{"failure", renewalResponse{err: errFakeRenewal}, msgHeartbeatFailed, map[string]any{
			"task_id": "task-1", "workflow_id": "workflow-1", "error": "worker: renewal: statement: fake: renewal statement failed",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newWiringHarness(t)
			answerRenewal(h.heartbeatConn, 1, tc.resp)
			cancel, result := h.startClaimed(t)
			h.tickers.fire()
			h.td.logs.waitForMessage(t, tc.msg)
			<-h.step.exited
			stopAndRequireNil(t, cancel, result)
			entries := heartbeatEntries(h.td.logs)
			if len(entries) != 1 || entries[0].level != slog.LevelWarn || entries[0].msg != tc.msg ||
				!reflect.DeepEqual(entries[0].attrs, tc.attrs) {
				t.Errorf("heartbeat entries = %+v, want one WARN %q %v", entries, tc.msg, tc.attrs)
			}
			assertOneClaimEntry(t, h.td.logs)
		})
	}

	t.Run("step return", func(t *testing.T) {
		h := newWiringHarness(t)
		cancel, result := h.startClaimed(t)
		h.tick(t, 1)
		close(h.step.release)
		stopAndRequireNil(t, cancel, result)
		if e := heartbeatEntries(h.td.logs); len(e) != 0 {
			t.Errorf("heartbeat entries = %+v, want none", e)
		}
		assertOneClaimEntry(t, h.td.logs)
	})

	t.Run("parent cancellation", func(t *testing.T) {
		h := newWiringHarness(t)
		cancel, result := h.startClaimed(t)
		cancel()
		<-h.td.drain.created
		h.td.drain.fire()
		assertDeadlineError(t, <-result)
		if e := heartbeatEntries(h.td.logs); len(e) != 0 {
			t.Errorf("heartbeat entries = %+v, want none", e)
		}
		assertOneClaimEntry(t, h.td.logs)
	})
}

func TestHeartbeatWiring_LogsNeverRevealSecrets(t *testing.T) {
	const (
		secretURL      = "postgres://u:s3cr%40pw@db.invalid/cronos"
		rawPassword    = "s3cr@pw"
		escapedPasswd  = "s3cr%40pw"
		payloadMarker  = "payload-sentinel-7c1"
		leaseTokenMark = "lease-token-sentinel-9f2"
	)
	h := newWiringHarness(t)
	h.td.d.cfg.DatabaseURL = secretURL
	h.mainConn.respond = func(int) claimResponse {
		return claimResponse{row: []driver.Value{"task-1", []byte(`{"secret":"` + payloadMarker + `"}`), leaseTokenMark, int64(1), "workflow-1"}}
	}
	answerRenewal(h.heartbeatConn, 1, renewalResponse{
		err: fmt.Errorf("%w: dial %s (password %s, escaped %s)", errFakeRenewal, secretURL, rawPassword, escapedPasswd),
	})
	cancel, result := h.startClaimed(t)
	h.tickers.fire()
	warning := h.td.logs.waitForMessage(t, msgHeartbeatFailed)
	<-h.step.exited
	stopAndRequireNil(t, cancel, result)

	forms := []string{secretURL, rawPassword, escapedPasswd, payloadMarker, leaseTokenMark}
	for _, e := range h.td.logs.snapshot() {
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
	if s, _ := warning.attrs["error"].(string); !strings.Contains(s, "[REDACTED]") {
		t.Errorf("warning error %q lacks [REDACTED]", s)
	}
}

func TestHeartbeatWiring_AttemptRejectsInvalidInterval(t *testing.T) {
	type fixture struct {
		d             *Daemon
		mainConn      *claimFakeConnector
		heartbeatConn *renewalFakeConnector
		tickers       *fakeRetryTimers
		step          *stepRecorder
		logs          *logStore
	}
	newFixture := func(t *testing.T, interval, ttl int) fixture {
		t.Helper()
		pools, mainConn, heartbeatConn := newHeartbeatFakePools(t)
		logger, logs := newRecordingLogger()
		f := fixture{
			d: New(), mainConn: mainConn, heartbeatConn: heartbeatConn,
			tickers: newFakeRetryTimers(), step: newStepRecorder(false), logs: logs,
		}
		cfg := validConfig()
		cfg.HeartbeatIntervalSeconds, cfg.LeaseTTLSeconds = interval, ttl
		f.d.cfg, f.d.pools, f.d.logger = cfg, pools, logger
		f.d.newHeartbeatTicker = f.tickers.factory
		f.d.withRenewalBound = newFakeRenewalBounds().withBound
		f.d.handleClaimedTask = f.step.step
		return f
	}
	assertNothingStarted := func(t *testing.T, f fixture) {
		t.Helper()
		if m, hb := f.mainConn.counts().connects, f.heartbeatConn.counts().connects; m != 0 || hb != 0 {
			t.Errorf("connects main=%d heartbeat=%d, want 0 and 0", m, hb)
		}
		if n := f.tickers.created.Load(); n != 0 {
			t.Errorf("%d heartbeat tickers, want 0", n)
		}
		if n := f.step.calls.Load(); n != 0 {
			t.Errorf("step called %d times, want 0", n)
		}
	}
	// assertFailed requires a warning whose error is exactly want (or no warning when want is "")
	// followed by one failed claim-attempt entry.
	assertFailed := func(t *testing.T, logs *logStore, want string) {
		t.Helper()
		entries := logs.snapshot()
		wantN := 1
		if want != "" {
			wantN = 2
		}
		if len(entries) != wantN {
			t.Fatalf("got %d entries, want %d: %+v", len(entries), wantN, entries)
		}
		if want != "" && (entries[0].msg != msgClaimFailed || entries[0].attrs["error"] != any(want)) {
			t.Errorf("warning = %+v, want %q with error %q", entries[0], msgClaimFailed, want)
		}
		last := entries[len(entries)-1]
		if last.msg != msgClaimAttempt || last.attrs["outcome"] != any("failed") {
			t.Errorf("entry = %+v, want %q outcome=failed", last, msgClaimAttempt)
		}
	}

	const (
		positive = "worker: invalid dependency: claim attempt: HEARTBEAT_INTERVAL_SECONDS must be greater than 0 (got %d)"
		half     = "worker: invalid dependency: claim attempt: HEARTBEAT_INTERVAL_SECONDS must be less than LEASE_TTL_SECONDS / 2 (got %d and %d)"
	)
	for _, tc := range []struct {
		name          string
		interval, ttl int
		want          string
	}{
		{"interval zero", 0, 30, fmt.Sprintf(positive, 0)},
		{"interval negative", -1, 30, fmt.Sprintf(positive, -1)},
		{"interval exactly half", 15, 30, fmt.Sprintf(half, 15, 30)},
		{"interval more than half", 20, 30, fmt.Sprintf(half, 20, 30)},
		{"interval zero with TTL zero", 0, 0, fmt.Sprintf(positive, 0)},
		{"TTL zero keeps the claim error", 10, 0, "worker: invalid claim input: Lease TTL must be greater than 0 (got 0)"},
		{"TTL negative keeps the claim error", 10, -1, "worker: invalid claim input: Lease TTL must be greater than 0 (got -1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, tc.interval, tc.ttl)
			sentinel := ErrInvalidDependency
			if strings.HasPrefix(tc.want, "worker: invalid claim input") {
				sentinel = errInvalidClaimInput // the S-15 claim validation, not the interval check
			}
			assertAttemptError(context.Background(), t, f.d, tc.want, sentinel)
			f.d.attemptClaim(context.Background(), triggerSweep)
			assertFailed(t, f.logs, tc.want)
			assertNothingStarted(t, f)
		})
	}

	t.Run("cancelled attempt context", func(t *testing.T) {
		f := newFixture(t, 0, 30)
		assertAttemptError(cancelledContext(), t, f.d, "", ErrInvalidDependency, context.Canceled)
		f.d.attemptClaim(cancelledContext(), triggerSweep)
		assertFailed(t, f.logs, "")
		assertNothingStarted(t, f)
	})

	t.Run("missing dependency wins", func(t *testing.T) {
		f := newFixture(t, 0, 30)
		f.d.pools = nil
		assertAttemptError(context.Background(), t, f.d,
			"worker: invalid dependency: claim attempt: Datastore pools are nil", ErrInvalidDependency)
		f.d.attemptClaim(context.Background(), triggerSweep)
		assertFailed(t, f.logs, "worker: invalid dependency: claim attempt: Datastore pools are nil")
		assertNothingStarted(t, f)
	})

	t.Run("huge interval", func(t *testing.T) {
		f := newFixture(t, 1<<40, math.MaxInt)
		f.d.handleClaimedTask = func(context.Context, claimedTask) (executionResult, bool) { return executionResult{}, false }
		f.d.attemptClaim(context.Background(), triggerSweep)
		awaitClaimOutcome(t, f.logs, claimOutcomeClaimed)
		if n := f.tickers.created.Load(); n != 1 {
			t.Fatalf("%d heartbeat tickers, want 1", n)
		}
		if got := f.tickers.duration(0); got != time.Duration(math.MaxInt64) {
			t.Errorf("heartbeat ticker period = %d, want math.MaxInt64", got)
		}
		if !f.tickers.allStopped() {
			t.Error("heartbeat ticker not stopped")
		}
	})
}

// assertAttemptError calls claimWithDaemonDependencies directly (these paths do no I/O) and
// requires a failed outcome whose error is want (when want is set) and matches every sentinel in is.
func assertAttemptError(ctx context.Context, t *testing.T, d *Daemon, want string, is ...error) {
	t.Helper()
	task, outcome, err := d.claimWithDaemonDependencies(ctx)
	if outcome != claimOutcomeFailed || task.id != "" || err == nil {
		t.Fatalf("claimWithDaemonDependencies() = (%q, %q, %v), want a failed outcome", task.id, outcome, err)
	}
	if want != "" && err.Error() != want {
		t.Errorf("error %q, want %q", err, want)
	}
	for _, sentinel := range is {
		if !errors.Is(err, sentinel) {
			t.Errorf("error %v does not match %v", err, sentinel)
		}
	}
}
