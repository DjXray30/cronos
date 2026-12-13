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
	"testing"
	"time"

	"cronos/internal/task"
)

// ---------------------------------------------------------------------------
// TC-112: the Daemon commits every executed Task once, on the Heartbeat pool, after its heartbeat
// has stopped; skips Cancelled executions and heartbeat-reported Lease loss or failure; bounds the
// commit by LEASE_TTL_SECONDS; and logs one entry plus at most one warning, never a secret.
// ---------------------------------------------------------------------------

// commitHarness is the TC-106 execution harness (production step, production claim attempt,
// Heartbeat fake answering commits) with fake commit bounds installed as withCommitBound.
type commitHarness struct {
	*executionHarness
	commitBounds *fakeRenewalBounds
	payload      string
}

func newCommitHarness(t *testing.T, payload string, respond func(int, *http.Request) scriptedAnswer) *commitHarness {
	t.Helper()
	h := newExecutionHarness(t, payload, "lease-token-1", respond)
	bounds := newFakeRenewalBounds()
	h.td.d.withCommitBound = bounds.withBound
	return &commitHarness{executionHarness: h, commitBounds: bounds, payload: payload}
}

// withClaimedAttempt makes every claim return the Task at the given post-claim attempt count.
func (h *commitHarness) withClaimedAttempt(attempt int64) *commitHarness {
	payload := h.payload
	h.mainConn.respond = func(int) claimResponse {
		return claimResponse{row: []driver.Value{"task-1", []byte(payload), "lease-token-1", attempt, "workflow-1"}}
	}
	return h
}

// runOnce runs the Daemon, fires one sweep, waits for the attempt (claim, execution and commit)
// to return and stops the Daemon, requiring Run to return nil.
func (h *commitHarness) runOnce(t *testing.T) {
	t.Helper()
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	<-attemptReturned
	stopAndRequireNil(t, cancel, result)
}

// commitStatements returns the commit statements the Heartbeat pool received, in order.
func (h *commitHarness) commitStatements() []recordedStatement {
	var out []recordedStatement
	for _, s := range h.heartbeatConn.recorded() {
		if isCommitStatement(s.query) {
			out = append(out, s)
		}
	}
	return out
}

// recordedQueries returns each statement's query, in order.
func recordedQueries(stmts []recordedStatement) []string {
	out := make([]string, len(stmts))
	for i, s := range stmts {
		out[i] = s.query
	}
	return out
}

// commitEntries returns every "worker task commit" entry.
func commitEntries(logs *logStore) []recordedEntry {
	var out []recordedEntry
	for _, e := range logs.snapshot() {
		if e.msg == msgTaskCommit {
			out = append(out, e)
		}
	}
	return out
}

// slogAttrsEqual reports whether got and want hold the same keys and values in the same order.
func slogAttrsEqual(got, want []slog.Attr) bool {
	return slices.EqualFunc(got, want, func(a, b slog.Attr) bool { return a.Equal(b) })
}

func attrKeys(attrs []slog.Attr) []string {
	keys := make([]string, len(attrs))
	for i, a := range attrs {
		keys[i] = a.Key
	}
	return keys
}

// assertCommitEntry checks one FR-013 entry for task-1 on workflow-1: DEBUG, with exactly task_id,
// workflow_id, attempt_count, outcome and, unless skipped, state, in that order.
func assertCommitEntry(t *testing.T, e recordedEntry, attempt int, outcome commitOutcome, state task.State) {
	t.Helper()
	want := []slog.Attr{
		slog.String("task_id", "task-1"),
		slog.String("workflow_id", "workflow-1"),
		slog.Int("attempt_count", attempt),
		slog.String("outcome", string(outcome)),
	}
	if outcome != commitSkipped {
		want = append(want, slog.String("state", string(state)))
	}
	if e.level != slog.LevelDebug || e.msg != msgTaskCommit || !slogAttrsEqual(e.ordered, want) {
		t.Errorf("commit entry = %s %q %v, want DEBUG %q %v", e.level, e.msg, e.ordered, msgTaskCommit, want)
	}
}

// assertCommitWarning checks one FR-014 warning: WARN msg with task_id, workflow_id,
// attempt_count, state and, when wantError, error, in that order.
func assertCommitWarning(t *testing.T, e recordedEntry, msg string, wantError bool) {
	t.Helper()
	want := []string{"task_id", "workflow_id", "attempt_count", "state"}
	if wantError {
		want = append(want, "error")
	}
	if e.level != slog.LevelWarn || e.msg != msg || !slices.Equal(attrKeys(e.ordered), want) {
		t.Errorf("warning = %s %q %v, want WARN %q with keys %v", e.level, e.msg, attrKeys(e.ordered), msg, want)
	}
}

// assertSingleCommitEntry requires exactly one commit entry, for task-1 on workflow-1 at attempt 1,
// with outcome and state.
func assertSingleCommitEntry(t *testing.T, logs *logStore, outcome commitOutcome, state task.State) {
	t.Helper()
	entries := commitEntries(logs)
	if len(entries) != 1 {
		t.Fatalf("commit entries = %+v, want exactly one", entries)
	}
	assertCommitEntry(t, entries[0], 1, outcome, state)
}

// requireNoCommitAccess fails if the Heartbeat pool saw a commit statement or a transaction.
func (h *commitHarness) requireNoCommitAccess(t *testing.T) {
	t.Helper()
	if stmts := h.commitStatements(); len(stmts) != 0 {
		t.Errorf("Heartbeat pool received commit statements %+v, want none", stmts)
	}
	if c := h.heartbeatConn.counts(); c.begins != 0 {
		t.Errorf("Heartbeat pool begins = %d, want 0", c.begins)
	}
}

// heldReply answers a try once release is closed (or the try's context ends) with answer.
func heldReply(release <-chan struct{}, answer scriptedAnswer) func(int, *http.Request) scriptedAnswer {
	return func(_ int, r *http.Request) scriptedAnswer {
		select {
		case <-release:
			return answer
		case <-r.Context().Done():
			return scriptedAnswer{block: true}
		}
	}
}

func TestCommitWiring_PathPerOutcome(t *testing.T) {
	cases := []struct {
		name    string
		answer  scriptedAnswer
		attempt int64
		stmts   []string
		state   task.State
		begins  int
	}{
		{"200 commits Succeeded", reply(http.StatusOK, "ok"), 1, successTransactionStatements, task.StateSucceeded, 1},
		{
			"404 at attempt 1 retries", reply(http.StatusNotFound, "no"), 1,
			[]string{retryCommitStatement, notifyEligibleStatement},
			task.StateEligible, 1,
		},
		{
			"404 at the last attempt fails terminally", reply(http.StatusNotFound, "no"), 3,
			terminalTransactionStatements,
			task.StateFailed, 1,
		},
		{
			"500 on every try retries", reply(http.StatusInternalServerError, "down"), 1,
			[]string{retryCommitStatement, notifyEligibleStatement},
			task.StateEligible, 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(tc.answer)).withClaimedAttempt(tc.attempt)
			h.runOnce(t)

			h.assertPoolDisciplineWithCommit(t, tc.stmts...)
			if c := h.heartbeatConn.counts(); c.begins != tc.begins || c.commits != tc.begins || c.rollbacks != 0 {
				t.Errorf("begins/commits/rollbacks = %d/%d/%d, want %d/%d/0", c.begins, c.commits, c.rollbacks, tc.begins, tc.begins)
			}
			if tc.state == task.StateSucceeded {
				want, err := encodeResultPayload(executionResult{outcome: executionSucceeded, tries: 1, statusCode: http.StatusOK, body: []byte("ok")})
				if err != nil {
					t.Fatalf("encodeResultPayload: %v", err)
				}
				if got := h.commitStatements()[0].args[0]; got != want {
					t.Errorf("stored result %v, want %s", got, want)
				}
			}
			entries := commitEntries(h.td.logs)
			if len(entries) != 1 {
				t.Fatalf("commit entries = %+v, want one", entries)
			}
			assertCommitEntry(t, entries[0], int(tc.attempt), commitCommitted, tc.state)
		})
	}
}

func TestCommitWiring_CommitAfterHeartbeatStops(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	h := newCommitHarness(t, wiringWebhookPayload, heldReply(release, reply(http.StatusOK, "ok")))
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	var (
		mu          sync.Mutex
		stepCtxErr  func() error
		errAtCommit error
	)
	d := h.td.d
	d.handleClaimedTask = func(ctx context.Context, task claimedTask) (executionResult, bool) {
		mu.Lock()
		stepCtxErr = ctx.Err
		mu.Unlock()
		return d.executeClaimedTask(ctx, task)
	}
	h.heartbeatConn.setCommitRespond(func(int, string) commitResponse {
		return commitResponse{rowsAffected: 1, hook: func(context.Context) {
			mu.Lock()
			errAtCommit = stepCtxErr()
			mu.Unlock()
		}}
	})
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	h.transport.waitForRequests(t, 1)
	h.tick(t, 1)
	h.tick(t, 2)
	once.Do(func() { close(release) })
	<-attemptReturned
	stopAndRequireNil(t, cancel, result)

	h.assertPoolDisciplineWithCommit(t, successTransactionStatements...)
	stmts := h.heartbeatConn.recorded()
	if len(stmts) != 6 || stmts[0].query != renewalStatement || stmts[1].query != renewalStatement {
		t.Fatalf("Heartbeat pool statements %d, want 2 renewals then the commit", len(stmts))
	}
	mu.Lock()
	defer mu.Unlock()
	if !errors.Is(errAtCommit, context.Canceled) {
		t.Errorf("step context error at the commit = %v, want context.Canceled (heartbeat stopped first)", errAtCommit)
	}
	assertSingleCommitEntry(t, h.td.logs, commitCommitted, task.StateSucceeded)
}

func TestCommitWiring_SkipsCancelled(t *testing.T) {
	h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(scriptedAnswer{block: true}))
	cancel, result := h.start(t)
	h.transport.waitForRequests(t, 1)
	cancel()
	<-h.td.drain.created
	h.td.drain.fire()
	assertDeadlineError(t, <-result)

	entry := executionEntries(h.td.logs)
	if len(entry) != 1 || entry[0].attrs["outcome"] != any(string(executionCancelled)) {
		t.Fatalf("execution entries %+v, want one Cancelled", entry)
	}
	if s, _ := entry[0].attrs["error"].(string); strings.Contains(s, "lease lost") || strings.Contains(s, "heartbeat failed") {
		t.Errorf("Cancelled reason %q names a heartbeat cause, want only the drain cancellation", s)
	}
	assertSingleCommitEntry(t, h.td.logs, commitSkipped, "")
	h.requireNoCommitAccess(t)
	if h.commitBounds.count() != 0 {
		t.Errorf("%d commit bounds created, want 0", h.commitBounds.count())
	}
}

func TestCommitWiring_SkipsAfterLeaseLoss(t *testing.T) {
	h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(scriptedAnswer{block: true}))
	answerRenewal(h.heartbeatConn, 1, renewalResponse{rowsAffected: 0})
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	h.transport.waitForRequests(t, 1)
	h.tickers.waitCreated(t, 1)
	h.tickers.fire()
	<-attemptReturned
	stopAndRequireNil(t, cancel, result)

	h.td.logs.waitForMessage(t, msgLeaseLost)
	if e := executionEntries(h.td.logs); len(e) != 1 || e[0].attrs["outcome"] != any(string(executionCancelled)) {
		t.Fatalf("execution entries %+v, want one Cancelled", e)
	}
	assertSingleCommitEntry(t, h.td.logs, commitSkipped, "")
	h.requireNoCommitAccess(t)
}

func TestCommitWiring_SkipsAfterHeartbeatFailure(t *testing.T) {
	t.Run("renewal error", func(t *testing.T) {
		h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(scriptedAnswer{block: true}))
		answerRenewal(h.heartbeatConn, 1, renewalResponse{err: errFakeRenewal})
		attemptReturned := h.wrapAttempt()
		cancel, result := h.start(t)
		h.transport.waitForRequests(t, 1)
		h.tickers.waitCreated(t, 1)
		h.tickers.fire()
		<-attemptReturned
		stopAndRequireNil(t, cancel, result)

		h.td.logs.waitForMessage(t, msgHeartbeatFailed)
		e := executionEntries(h.td.logs)
		if len(e) != 1 || e[0].attrs["outcome"] != any(string(executionCancelled)) {
			t.Fatalf("execution entries %+v, want one Cancelled", e)
		}
		if s, _ := e[0].attrs["error"].(string); !strings.Contains(s, "worker: heartbeat failed") {
			t.Errorf("Cancelled reason %q, want the heartbeat failure", s)
		}
		assertSingleCommitEntry(t, h.td.logs, commitSkipped, "")
		h.requireNoCommitAccess(t)
	})
	t.Run("success after lease loss", func(t *testing.T) {
		release := make(chan struct{})
		var once sync.Once
		h := newCommitHarness(t, wiringWebhookPayload, func(int, *http.Request) scriptedAnswer {
			<-release // deliberately ignores the request context
			return reply(http.StatusOK, "late but complete")
		})
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		answerRenewal(h.heartbeatConn, 1, renewalResponse{rowsAffected: 0})
		attemptReturned := h.wrapAttempt()
		cancel, result := h.start(t)
		h.transport.waitForRequests(t, 1)
		h.tickers.waitCreated(t, 1)
		h.tickers.fire()
		h.td.logs.waitForMessage(t, msgLeaseLost)
		once.Do(func() { close(release) })
		<-attemptReturned
		stopAndRequireNil(t, cancel, result)

		entries := h.td.logs.snapshot()
		execAt := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgTaskExecuted })
		commitAt := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgTaskCommit })
		if execAt < 0 || entries[execAt].attrs["outcome"] != any(string(executionSucceeded)) || commitAt <= execAt {
			t.Fatalf("entries %+v, want a success execution entry, then the commit entry", entries)
		}
		assertSingleCommitEntry(t, h.td.logs, commitSkipped, "")
		h.requireNoCommitAccess(t)
	})
	// The success-after-failure case exercises the errHeartbeatFailed cause on its own: the
	// execution is a Success, so only the heartbeat's verdict can skip the commit.
	t.Run("success after renewal error", func(t *testing.T) {
		release := make(chan struct{})
		var once sync.Once
		h := newCommitHarness(t, wiringWebhookPayload, func(int, *http.Request) scriptedAnswer {
			<-release // deliberately ignores the request context
			return reply(http.StatusOK, "late but complete")
		})
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		answerRenewal(h.heartbeatConn, 1, renewalResponse{err: errFakeRenewal})
		attemptReturned := h.wrapAttempt()
		cancel, result := h.start(t)
		h.transport.waitForRequests(t, 1)
		h.tickers.waitCreated(t, 1)
		h.tickers.fire()
		h.td.logs.waitForMessage(t, msgHeartbeatFailed)
		once.Do(func() { close(release) })
		<-attemptReturned
		stopAndRequireNil(t, cancel, result)

		entries := h.td.logs.snapshot()
		execAt := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgTaskExecuted })
		commitAt := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgTaskCommit })
		if execAt < 0 || entries[execAt].attrs["outcome"] != any(string(executionSucceeded)) || commitAt <= execAt {
			t.Fatalf("entries %+v, want a success execution entry, then the commit entry", entries)
		}
		if slices.ContainsFunc(entries, func(e recordedEntry) bool { return e.msg == msgLeaseLost }) {
			t.Fatalf("entries %+v include a lease-lost entry, want only the heartbeat failure", entries)
		}
		assertSingleCommitEntry(t, h.td.logs, commitSkipped, "")
		h.requireNoCommitAccess(t)
	})
}

func TestCommitWiring_CommitOnlyOnHeartbeatPool(t *testing.T) {
	for _, answer := range []scriptedAnswer{reply(http.StatusOK, "ok"), reply(http.StatusNotFound, "no")} {
		h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(answer))
		h.runOnce(t)
		for _, s := range h.mainConn.recorded() {
			if s.query != claimStatement {
				t.Errorf("Main pool received %q, want only claimStatement", s.query)
			}
		}
		if len(h.commitStatements()) == 0 {
			t.Error("no commit statement reached the Heartbeat pool")
		}
	}
}

func TestCommitWiring_CommitBoundExpires(t *testing.T) {
	h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
	h.heartbeatConn.setCommitRespond(func(int, string) commitResponse {
		return commitResponse{err: errCommitFakeUnrelated, hook: func(ctx context.Context) { <-ctx.Done() }}
	})
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	h.commitBounds.waitCreated(t, 1)
	if got := h.commitBounds.duration(0); got != 30*time.Second {
		t.Errorf("commit bound = %s, want LEASE_TTL_SECONDS (30s)", got)
	}
	h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == 1 })
	h.commitBounds.expire(0)
	<-attemptReturned
	stopAndRequireNil(t, cancel, result)

	warning := h.td.logs.waitForMessage(t, msgCommitFailed)
	assertCommitWarning(t, warning, msgCommitFailed, true)
	if s, _ := warning.attrs["error"].(string); !strings.Contains(s, "context deadline exceeded") {
		t.Errorf("warning error %q, want it to mention context deadline exceeded", s)
	}
	assertSingleCommitEntry(t, h.td.logs, commitFailed, task.StateSucceeded)
	if !h.commitBounds.allReleased() {
		t.Error("commit bound not released")
	}
}

func TestCommitWiring_BoundReleasedOnEveryPath(t *testing.T) {
	cases := []struct {
		name    string
		attempt int64
		respond func(int, string) commitResponse
		outcome commitOutcome
	}{
		{"committed", 1, nil, commitCommitted},
		{"rejected", 1, func(int, string) commitResponse { return commitResponse{rowsAffected: 0} }, commitRejected},
		{"failed", 1, func(int, string) commitResponse { return commitResponse{err: errCommitFakeStatement} }, commitFailed},
		{"input validation failed", 0, nil, commitFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok"))).withClaimedAttempt(tc.attempt)
			h.heartbeatConn.setCommitRespond(tc.respond)
			h.runOnce(t)
			if h.commitBounds.count() != 1 || !h.commitBounds.allReleased() {
				t.Errorf("commit bounds created %d, all released %v; want 1 and true", h.commitBounds.count(), h.commitBounds.allReleased())
			}
			entries := commitEntries(h.td.logs)
			if len(entries) != 1 || entries[0].attrs["outcome"] != any(string(tc.outcome)) {
				t.Errorf("commit entries %+v, want one with outcome %s", entries, tc.outcome)
			}
		})
	}
}

func TestCommitWiring_DrainDuringCommit(t *testing.T) {
	h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
	h.heartbeatConn.setCommitRespond(func(int, string) commitResponse {
		return commitResponse{err: errCommitFakeUnrelated, hook: func(ctx context.Context) { <-ctx.Done() }}
	})
	cancel, result := h.start(t)
	h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == 1 })
	cancel()
	<-h.td.drain.created
	h.td.drain.fire()
	assertDeadlineError(t, <-result)

	if n := h.td.logs.countMessage(msgCommitFailed); n != 0 {
		t.Errorf("%d %q warnings on the drain's own cancellation, want 0", n, msgCommitFailed)
	}
	assertSingleCommitEntry(t, h.td.logs, commitFailed, task.StateSucceeded)
}

func TestCommitWiring_StopDuringExecutionCommits(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	h := newCommitHarness(t, wiringWebhookPayload, heldReply(release, reply(http.StatusOK, "ok")))
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	cancel, result := h.start(t)
	h.transport.waitForRequests(t, 1)
	cancel()
	<-h.td.drain.created
	once.Do(func() { close(release) })
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if got := recordedQueries(h.commitStatements()); !slices.Equal(got, successTransactionStatements) {
		t.Errorf("commit statements %q, want the success transaction", got)
	}
	assertSingleCommitEntry(t, h.td.logs, commitCommitted, task.StateSucceeded)
}

func TestCommitWiring_FailedCommitNotRetried(t *testing.T) {
	h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
	h.heartbeatConn.setCommitRespond(func(call int, _ string) commitResponse {
		if call == 1 {
			return commitResponse{err: errCommitFakeStatement}
		}
		return commitResponse{rowsAffected: 1}
	})
	cancel, result := h.start(t)
	h.td.logs.waitForMessageCount(t, msgTaskCommit, 1)
	if n := len(h.commitStatements()); n != 1 {
		t.Fatalf("%d commit statements after the failure, want 1 (no retry)", n)
	}
	if n := h.td.logs.countMessage(msgCommitFailed); n != 1 {
		t.Fatalf("%d %q warnings, want 1", n, msgCommitFailed)
	}
	h.td.ticker.fire()
	h.td.logs.waitForMessageCount(t, msgTaskCommit, 2)
	stopAndRequireNil(t, cancel, result)

	entries := commitEntries(h.td.logs)
	if entries[0].attrs["outcome"] != any(string(commitFailed)) || entries[1].attrs["outcome"] != any(string(commitCommitted)) {
		t.Errorf("commit entries %+v, want failed then committed", entries)
	}
	if n := len(h.commitStatements()); n != 5 {
		t.Errorf("%d commit statements, want 5 (the failed update, then the committed success transaction)", n)
	}
}

func TestCommitWiring_RejectedWarnings(t *testing.T) {
	const secretDSN = "postgres://u:s3cr%40pw@db.invalid/cronos"
	t.Run("success path", func(t *testing.T) {
		h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
		h.heartbeatConn.setCommitRespond(func(int, string) commitResponse { return commitResponse{rowsAffected: 0} })
		h.runOnce(t)
		warning := h.td.logs.waitForMessage(t, msgCommitRejected)
		assertCommitWarning(t, warning, msgCommitRejected, false)
		assertSingleCommitEntry(t, h.td.logs, commitRejected, task.StateSucceeded)
	})
	t.Run("retry path with a failed rollback", func(t *testing.T) {
		h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusNotFound, "no")))
		h.td.d.cfg.DatabaseURL = secretDSN
		h.heartbeatConn.setCommitRespond(func(int, string) commitResponse { return commitResponse{rowsAffected: 0} })
		h.heartbeatConn.mu.Lock()
		h.heartbeatConn.rollbackErr = fmt.Errorf("%w: dial %s", errCommitFakeRollback, secretDSN)
		h.heartbeatConn.mu.Unlock()
		h.runOnce(t)
		warning := h.td.logs.waitForMessage(t, msgCommitRejected)
		assertCommitWarning(t, warning, msgCommitRejected, true)
		if s, _ := warning.attrs["error"].(string); !strings.Contains(s, "[REDACTED]") || strings.Contains(s, "s3cr") {
			t.Errorf("warning error %q, want the rollback error redacted", s)
		}
		assertSingleCommitEntry(t, h.td.logs, commitRejected, task.StateEligible)
	})
}

func TestCommitWiring_InvalidInputFails(t *testing.T) {
	h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok"))).withClaimedAttempt(0)
	h.runOnce(t)
	warning := h.td.logs.waitForMessage(t, msgCommitFailed)
	assertCommitWarning(t, warning, msgCommitFailed, true)
	if s, _ := warning.attrs["error"].(string); !strings.Contains(s, "attempt count must be greater than 0 (got 0)") {
		t.Errorf("warning error %q, want the attempt count problem", s)
	}
	entries := commitEntries(h.td.logs)
	if len(entries) != 1 {
		t.Fatalf("commit entries %+v, want one", entries)
	}
	assertCommitEntry(t, entries[0], 0, commitFailed, task.StateSucceeded)
	h.requireNoCommitAccess(t)
}

func TestCommitWiring_LogEntries(t *testing.T) {
	cases := []struct {
		name    string
		answer  scriptedAnswer
		respond func(int, string) commitResponse
		lease   bool // the first renewal reports Lease loss
		outcome commitOutcome
		state   task.State
		warning string
		withErr bool
	}{
		{"committed", reply(http.StatusOK, "ok"), nil, false, commitCommitted, task.StateSucceeded, "", false},
		{
			"rejected", reply(http.StatusOK, "ok"), func(int, string) commitResponse { return commitResponse{rowsAffected: 0} },
			false, commitRejected, task.StateSucceeded, msgCommitRejected, false,
		},
		{
			"failed", reply(http.StatusNotFound, "no"), func(int, string) commitResponse { return commitResponse{err: errCommitFakeStatement} },
			false, commitFailed, task.StateEligible, msgCommitFailed, true,
		},
		{"skipped", scriptedAnswer{block: true}, nil, true, commitSkipped, "", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(tc.answer))
			h.heartbeatConn.setCommitRespond(tc.respond)
			attemptReturned := h.wrapAttempt()
			cancel, result := h.start(t)
			if tc.lease {
				answerRenewal(h.heartbeatConn, 1, renewalResponse{rowsAffected: 0})
				h.transport.waitForRequests(t, 1)
				h.tickers.waitCreated(t, 1)
				h.tickers.fire()
			}
			<-attemptReturned
			stopAndRequireNil(t, cancel, result)

			entries := h.td.logs.snapshot()
			execAt := slices.IndexFunc(entries, func(e recordedEntry) bool {
				return e.msg == msgTaskExecuted || e.msg == msgTaskExecutionFailed
			})
			commitAt := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgTaskCommit })
			if execAt < 0 || commitAt <= execAt {
				t.Fatalf("entries %+v, want the execution entry before the commit entry", entries)
			}
			assertCommitEntry(t, entries[commitAt], 1, tc.outcome, tc.state)
			warnings := slices.IndexFunc(entries, func(e recordedEntry) bool {
				return e.msg == msgCommitRejected || e.msg == msgCommitFailed
			})
			switch {
			case tc.warning == "" && warnings >= 0:
				t.Errorf("unexpected warning %+v", entries[warnings])
			case tc.warning != "":
				if warnings < 0 || warnings != commitAt-1 || warnings <= execAt {
					t.Fatalf("entries %+v, want the warning right before the commit entry, after the execution entry", entries)
				}
				assertCommitWarning(t, entries[warnings], tc.warning, tc.withErr)
				if got := entries[warnings].ordered[3]; !got.Equal(slog.String("state", string(tc.state))) {
					t.Errorf("warning state %v, want %s", got, tc.state)
				}
			}
		})
	}
}

func TestCommitWiring_LogsNeverRevealSecrets(t *testing.T) {
	const (
		secretDSN      = "postgres://u:s3cr%40pw@db.invalid/cronos"
		rawPassword    = "s3cr@pw"
		escapedPasswd  = "s3cr%40pw"
		payloadMarker  = "payload-sentinel-c0mm1t"
		responseBody   = "response-body-sentinel-c0mm1t"
		leaseTokenMark = "lease-token-sentinel-c0mm1t"
	)
	payload := `{"url":"http://receiver.test/hook","body":{"note":"` + payloadMarker + `"}}`
	forms := []string{secretDSN, rawPassword, escapedPasswd, payloadMarker, responseBody, leaseTokenMark}
	dsnErr := fmt.Errorf("%w: dial %s (password %s, escaped %s)", errCommitFakeStatement, secretDSN, rawPassword, escapedPasswd)
	rbErr := fmt.Errorf("%w: dial %s (password %s, escaped %s)", errCommitFakeRollback, secretDSN, rawPassword, escapedPasswd)

	for _, tc := range []struct {
		name        string
		answer      scriptedAnswer
		respond     func(int, string) commitResponse
		rollbackErr error
	}{
		{"failed success commit", reply(http.StatusOK, responseBody), func(int, string) commitResponse { return commitResponse{err: dsnErr} }, nil},
		{
			"rejected retry with failed rollback", reply(http.StatusNotFound, responseBody),
			func(int, string) commitResponse { return commitResponse{rowsAffected: 0} }, rbErr,
		},
		{
			"failed retry with failed rollback", reply(http.StatusNotFound, responseBody),
			func(int, string) commitResponse { return commitResponse{err: dsnErr} }, rbErr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newCommitHarness(t, payload, alwaysReply(tc.answer))
			h.mainConn.respond = func(int) claimResponse {
				return claimResponse{row: []driver.Value{"task-1", []byte(payload), leaseTokenMark, int64(1), "workflow-1"}}
			}
			h.td.d.cfg.DatabaseURL = secretDSN
			h.heartbeatConn.setCommitRespond(tc.respond)
			h.heartbeatConn.mu.Lock()
			h.heartbeatConn.rollbackErr = tc.rollbackErr
			h.heartbeatConn.mu.Unlock()
			h.runOnce(t)

			if n := h.td.logs.countMessage(msgCommitFailed) + h.td.logs.countMessage(msgCommitRejected); n != 1 {
				t.Fatalf("%d commit warnings, want 1", n)
			}
			if stmts := h.commitStatements(); len(stmts) == 0 || !slices.Contains(stmts[0].args, driver.Value(leaseTokenMark)) {
				t.Fatalf("commit statements %+v, want the Lease token passed as an argument", stmts)
			}
			for _, e := range h.td.logs.snapshot() {
				texts := []string{e.msg}
				for _, a := range e.ordered {
					texts = append(texts, a.Value.String())
				}
				for _, text := range texts {
					for _, form := range forms {
						if strings.Contains(text, form) {
							t.Errorf("entry %q leaks %q in %q", e.msg, form, text)
						}
					}
				}
			}
		})
	}
}

func TestCommitWiring_ClaimAttemptRejectsNonPositiveMaxAttempts(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		pools, mainConn, _ := newHeartbeatFakePools(t)
		td := newTestDaemon(t, pools)
		td.d.cfg.MaxTaskAttempts = 0
		assertAttemptError(context.Background(), t, td.d,
			"worker: invalid dependency: claim attempt: MAX_TASK_ATTEMPTS must be greater than 0 (got 0)", ErrInvalidDependency)
		if n := len(mainConn.recorded()); n != 0 {
			t.Errorf("Main pool received %d statements, want 0", n)
		}
	})
	t.Run("interval reported first", func(t *testing.T) {
		pools, mainConn, _ := newHeartbeatFakePools(t)
		td := newTestDaemon(t, pools)
		td.d.cfg.MaxTaskAttempts, td.d.cfg.HeartbeatIntervalSeconds = 0, 0
		assertAttemptError(context.Background(), t, td.d,
			"worker: invalid dependency: claim attempt: HEARTBEAT_INTERVAL_SECONDS must be greater than 0 (got 0)", ErrInvalidDependency)
		if n := len(mainConn.recorded()); n != 0 {
			t.Errorf("Main pool received %d statements, want 0", n)
		}
	})
}

// ---------------------------------------------------------------------------
// TC-134: the success transaction, including its DAG evaluation, runs under the commit bound and
// the drain bound, only on the Heartbeat pool, with S-18's log entries unchanged (021/FR-007,
// FR-008, FR-011).
// ---------------------------------------------------------------------------

// blockInStatement answers every commit statement with one row, except query, which blocks until
// its context ends and then fails.
func blockInStatement(query string) func(int, string) commitResponse {
	return func(_ int, q string) commitResponse {
		if q != query {
			return commitResponse{rowsAffected: 1}
		}
		return commitResponse{err: errCommitFakeUnrelated, hook: func(ctx context.Context) { <-ctx.Done() }}
	}
}

func TestCommitWiring_SuccessBoundExpiresDuringEvaluation(t *testing.T) {
	for i, step := range evaluationSteps {
		t.Run(step, func(t *testing.T) {
			h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
			h.heartbeatConn.setCommitRespond(blockInStatement(evaluationStatements[i]))
			attemptReturned := h.wrapAttempt()
			cancel, result := h.start(t)
			h.commitBounds.waitCreated(t, 1)
			h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == i+2 })
			h.commitBounds.expire(0)
			<-attemptReturned
			stopAndRequireNil(t, cancel, result)

			if got := recordedQueries(h.commitStatements()); !slices.Equal(got, successTransactionStatements[:i+2]) {
				t.Errorf("commit statements %q, want %q", got, successTransactionStatements[:i+2])
			}
			if n := h.td.logs.countMessage(msgCommitFailed); n != 1 {
				t.Fatalf("%d %q warnings, want 1", n, msgCommitFailed)
			}
			warning := h.td.logs.waitForMessage(t, msgCommitFailed)
			assertCommitWarning(t, warning, msgCommitFailed, true)
			s, _ := warning.attrs["error"].(string)
			if !strings.Contains(s, "context deadline exceeded") || !strings.Contains(s, "evaluate: worker: DAG evaluation: "+step) {
				t.Errorf("warning error %q, want the %s step and context deadline exceeded", s, step)
			}
			assertSingleCommitEntry(t, h.td.logs, commitFailed, task.StateSucceeded)
			if c := h.heartbeatConn.counts(); c.begins != 1 || c.commits != 0 {
				t.Errorf("begins/commits = %d/%d, want 1/0", c.begins, c.commits)
			}
			if !h.commitBounds.allReleased() {
				t.Error("commit bound not released")
			}
		})
	}
}

func TestCommitWiring_DrainDuringEvaluation(t *testing.T) {
	for i, step := range evaluationSteps {
		t.Run(step, func(t *testing.T) {
			h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
			h.heartbeatConn.setCommitRespond(blockInStatement(evaluationStatements[i]))
			cancel, result := h.start(t)
			h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == i+2 })
			cancel()
			<-h.td.drain.created
			h.td.drain.fire()
			assertDeadlineError(t, <-result)

			if n := h.td.logs.countMessage(msgCommitFailed); n != 0 {
				t.Errorf("%d %q warnings on the drain's own cancellation, want 0", n, msgCommitFailed)
			}
			assertSingleCommitEntry(t, h.td.logs, commitFailed, task.StateSucceeded)
			if c := h.heartbeatConn.counts(); c.commits != 0 {
				t.Errorf("commits = %d, want 0", c.commits)
			}
		})
	}
}

func TestCommitWiring_SuccessTransactionOnHeartbeatPool(t *testing.T) {
	h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
	h.runOnce(t)

	claims := 0
	for _, s := range h.mainConn.recorded() {
		if s.query != claimStatement {
			t.Errorf("Main pool received %q, want only claimStatement", s.query)
			continue
		}
		claims++
	}
	// Each claim is its own Main-pool transaction; the success transaction adds none there.
	if c := h.mainConn.counts(); c.begins != claims {
		t.Errorf("Main pool begins = %d, want %d (one per claim, none for the commit)", c.begins, claims)
	}
	if got := recordedQueries(h.commitStatements()); !slices.Equal(got, successTransactionStatements) {
		t.Errorf("Heartbeat pool commit statements %q, want %q", got, successTransactionStatements)
	}
	if c := h.heartbeatConn.counts(); c.begins != 1 || c.commits != 1 || c.rollbacks != 0 {
		t.Errorf("Heartbeat begins/commits/rollbacks = %d/%d/%d, want 1/1/0", c.begins, c.commits, c.rollbacks)
	}
	assertSingleCommitEntry(t, h.td.logs, commitCommitted, task.StateSucceeded)
}

func TestCommitWiring_SuccessRejectedRollbackRedacted(t *testing.T) {
	const secretDSN = "postgres://u:s3cr%40pw@db.invalid/cronos"
	h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
	h.td.d.cfg.DatabaseURL = secretDSN
	h.heartbeatConn.setCommitRespond(func(int, string) commitResponse { return commitResponse{rowsAffected: 0} })
	h.heartbeatConn.mu.Lock()
	h.heartbeatConn.rollbackErr = fmt.Errorf("%w: dial %s", errCommitFakeRollback, secretDSN)
	h.heartbeatConn.mu.Unlock()
	h.runOnce(t)

	if got := recordedQueries(h.commitStatements()); !slices.Equal(got, []string{successCommitStatement}) {
		t.Errorf("commit statements %q, want only the success update", got)
	}
	if c := h.heartbeatConn.counts(); c.begins != 1 || c.commits != 0 || c.rollbacks != 1 {
		t.Errorf("begins/commits/rollbacks = %d/%d/%d, want 1/0/1", c.begins, c.commits, c.rollbacks)
	}
	if n := h.td.logs.countMessage(msgCommitRejected); n != 1 {
		t.Fatalf("%d %q warnings, want 1", n, msgCommitRejected)
	}
	warning := h.td.logs.waitForMessage(t, msgCommitRejected)
	assertCommitWarning(t, warning, msgCommitRejected, true)
	if s, _ := warning.attrs["error"].(string); !strings.Contains(s, "[REDACTED]") || strings.Contains(s, "s3cr") {
		t.Errorf("warning error %q, want the rollback error redacted", s)
	}
	assertSingleCommitEntry(t, h.td.logs, commitRejected, task.StateSucceeded)
}

// ---------------------------------------------------------------------------
// TC-143: the terminal transaction, including its failure evaluation, runs under the commit bound
// and the drain bound, only on the Heartbeat pool, with S-18's log entries unchanged (022/FR-007,
// FR-008, FR-011).
// ---------------------------------------------------------------------------

// terminalAttempt is the post-claim attempt count at which a failed execution commits terminally
// under the test Daemon's MAX_TASK_ATTEMPTS.
const terminalAttempt = 3

// newTerminalCommitHarness is a commit harness whose claims return the Task at its last attempt and
// whose receiver answers 404, so every execution commits terminally.
func newTerminalCommitHarness(t *testing.T) *commitHarness {
	t.Helper()
	return newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusNotFound, "no"))).
		withClaimedAttempt(terminalAttempt)
}

// assertSingleTerminalEntry requires exactly one commit entry, for task-1 on workflow-1 at the
// terminal attempt, with outcome and state Failed.
func assertSingleTerminalEntry(t *testing.T, logs *logStore, outcome commitOutcome) {
	t.Helper()
	entries := commitEntries(logs)
	if len(entries) != 1 {
		t.Fatalf("commit entries = %+v, want exactly one", entries)
	}
	assertCommitEntry(t, entries[0], terminalAttempt, outcome, task.StateFailed)
}

func TestCommitWiring_TerminalBoundExpiresDuringEvaluation(t *testing.T) {
	for i, step := range failureEvaluationSteps {
		t.Run(step, func(t *testing.T) {
			h := newTerminalCommitHarness(t)
			h.heartbeatConn.setCommitRespond(blockInStatement(failureEvaluationStatements[i]))
			attemptReturned := h.wrapAttempt()
			cancel, result := h.start(t)
			h.commitBounds.waitCreated(t, 1)
			h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == i+2 })
			h.commitBounds.expire(0)
			<-attemptReturned
			stopAndRequireNil(t, cancel, result)

			if got := recordedQueries(h.commitStatements()); !slices.Equal(got, terminalTransactionStatements[:i+2]) {
				t.Errorf("commit statements %q, want %q", got, terminalTransactionStatements[:i+2])
			}
			if n := h.td.logs.countMessage(msgCommitFailed); n != 1 {
				t.Fatalf("%d %q warnings, want 1", n, msgCommitFailed)
			}
			warning := h.td.logs.waitForMessage(t, msgCommitFailed)
			assertCommitWarning(t, warning, msgCommitFailed, true)
			s, _ := warning.attrs["error"].(string)
			if !strings.Contains(s, "context deadline exceeded") || !strings.Contains(s, "evaluate: worker: DAG evaluation: "+step) {
				t.Errorf("warning error %q, want the %s step and context deadline exceeded", s, step)
			}
			assertSingleTerminalEntry(t, h.td.logs, commitFailed)
			if c := h.heartbeatConn.counts(); c.begins != 1 || c.commits != 0 {
				t.Errorf("begins/commits = %d/%d, want 1/0", c.begins, c.commits)
			}
			if !h.commitBounds.allReleased() {
				t.Error("commit bound not released")
			}
		})
	}
}

func TestCommitWiring_TerminalDrainDuringEvaluation(t *testing.T) {
	for i, step := range failureEvaluationSteps {
		t.Run(step, func(t *testing.T) {
			h := newTerminalCommitHarness(t)
			h.heartbeatConn.setCommitRespond(blockInStatement(failureEvaluationStatements[i]))
			cancel, result := h.start(t)
			h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == i+2 })
			cancel()
			<-h.td.drain.created
			h.td.drain.fire()
			assertDeadlineError(t, <-result)

			if n := h.td.logs.countMessage(msgCommitFailed); n != 0 {
				t.Errorf("%d %q warnings on the drain's own cancellation, want 0", n, msgCommitFailed)
			}
			assertSingleTerminalEntry(t, h.td.logs, commitFailed)
			if c := h.heartbeatConn.counts(); c.commits != 0 {
				t.Errorf("commits = %d, want 0", c.commits)
			}
		})
	}
}

func TestCommitWiring_TerminalTransactionOnHeartbeatPool(t *testing.T) {
	h := newTerminalCommitHarness(t)
	h.runOnce(t)

	claims := 0
	for _, s := range h.mainConn.recorded() {
		if s.query != claimStatement {
			t.Errorf("Main pool received %q, want only claimStatement", s.query)
			continue
		}
		claims++
	}
	// Each claim is its own Main-pool transaction; the terminal transaction adds none there.
	if c := h.mainConn.counts(); c.begins != claims {
		t.Errorf("Main pool begins = %d, want %d (one per claim, none for the commit)", c.begins, claims)
	}
	if got := recordedQueries(h.commitStatements()); !slices.Equal(got, terminalTransactionStatements) {
		t.Errorf("Heartbeat pool commit statements %q, want %q", got, terminalTransactionStatements)
	}
	if c := h.heartbeatConn.counts(); c.begins != 1 || c.commits != 1 || c.rollbacks != 0 {
		t.Errorf("Heartbeat begins/commits/rollbacks = %d/%d/%d, want 1/1/0", c.begins, c.commits, c.rollbacks)
	}
	assertSingleTerminalEntry(t, h.td.logs, commitCommitted)
}

func TestCommitWiring_TerminalRejectedRollbackRedacted(t *testing.T) {
	const secretDSN = "postgres://u:s3cr%40pw@db.invalid/cronos"
	h := newTerminalCommitHarness(t)
	h.td.d.cfg.DatabaseURL = secretDSN
	h.heartbeatConn.setCommitRespond(func(int, string) commitResponse { return commitResponse{rowsAffected: 0} })
	h.heartbeatConn.mu.Lock()
	h.heartbeatConn.rollbackErr = fmt.Errorf("%w: dial %s", errCommitFakeRollback, secretDSN)
	h.heartbeatConn.mu.Unlock()
	h.runOnce(t)

	if got := recordedQueries(h.commitStatements()); !slices.Equal(got, []string{terminalCommitStatement}) {
		t.Errorf("commit statements %q, want only the terminal update", got)
	}
	if c := h.heartbeatConn.counts(); c.begins != 1 || c.commits != 0 || c.rollbacks != 1 {
		t.Errorf("begins/commits/rollbacks = %d/%d/%d, want 1/0/1", c.begins, c.commits, c.rollbacks)
	}
	if n := h.td.logs.countMessage(msgCommitRejected); n != 1 {
		t.Fatalf("%d %q warnings, want 1", n, msgCommitRejected)
	}
	warning := h.td.logs.waitForMessage(t, msgCommitRejected)
	assertCommitWarning(t, warning, msgCommitRejected, true)
	if s, _ := warning.attrs["error"].(string); !strings.Contains(s, "[REDACTED]") || strings.Contains(s, "s3cr") {
		t.Errorf("warning error %q, want the rollback error redacted", s)
	}
	assertSingleTerminalEntry(t, h.td.logs, commitRejected)
}
