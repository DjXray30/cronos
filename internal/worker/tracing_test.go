package worker

import (
	"context"
	"database/sql/driver"
	"errors"
	"maps"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"cronos/internal/tracing"
)

// ---------------------------------------------------------------------------
// TC-156 / TC-157: Worker lifecycle spans, recorded in memory with the S-15..S-18 fakes. Every
// span is read only after the attempt (or Run) has returned, so every span has ended.
// ---------------------------------------------------------------------------

const traceWorkflowID = "7d444840-9dc0-41d1-b245-5ffdce74fad2"

var traceWorkflowHex = strings.ReplaceAll(traceWorkflowID, "-", "")

// waitBound bounds every wait on a signal in these tests; reaching it fails the test.
const waitBound = 10 * time.Second

// useRecorder makes td's Daemon record into a new in-memory recorder.
func useRecorder(t *testing.T, td *testDaemon) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := tracing.NewTracerProvider("cronos-test", "worker", sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	td.d.tracer = tp.Tracer(tracing.ScopeName)
	return rec
}

// claimedRow is a claim answer for task-1 of the trace Workflow.
func claimedRow(payload, token string, attempt int64) claimResponse {
	return claimResponse{row: []driver.Value{"task-1", []byte(payload), token, attempt, traceWorkflowID}}
}

func spansNamed(rec *tracetest.SpanRecorder, name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// waitForEndedSpans blocks until at least n spans named name have ended. A renewal's statement is
// sent before its span ends, so tests that assert an outcome wait for the span itself.
func waitForEndedSpans(t *testing.T, rec *tracetest.SpanRecorder, name string, n int) {
	t.Helper()
	deadline := time.Now().Add(waitBound)
	for len(spansNamed(rec, name)) < n {
		if time.Now().After(deadline) {
			t.Fatalf("%d %q spans ended within %v, want %d (all: %v)", len(spansNamed(rec, name)), name, waitBound, n, spanNames(rec))
		}
		time.Sleep(time.Millisecond)
	}
}

func oneSpanNamed(t *testing.T, rec *tracetest.SpanRecorder, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	spans := spansNamed(rec, name)
	if len(spans) != 1 {
		t.Fatalf("%d %q spans, want 1 (all: %v)", len(spans), name, spanNames(rec))
	}
	return spans[0]
}

// Errors the fakes return.
var (
	errClaimBroke   = errors.New("claim broke")
	errRenewalBroke = errors.New("renewal broke")
)

func spanNames(rec *tracetest.SpanRecorder) []string {
	ended := rec.Ended()
	out := make([]string, 0, len(ended))
	for _, s := range ended {
		out = append(out, s.Name())
	}
	return out
}

func attrsOf(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	out := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		out[kv.Key] = kv.Value
	}
	return out
}

// assertUnderRoot requires s to be in the trace Workflow's trace as a child of its derived root.
func assertUnderRoot(t *testing.T, s sdktrace.ReadOnlySpan) {
	t.Helper()
	if s.SpanContext().TraceID().String() != traceWorkflowHex {
		t.Errorf("%q trace ID = %s, want %s", s.Name(), s.SpanContext().TraceID(), traceWorkflowHex)
	}
	if p := s.Parent(); !p.IsRemote() || p.SpanID().String() != traceWorkflowHex[16:] {
		t.Errorf("%q parent = %v, want the derived root", s.Name(), p)
	}
}

// assertTaskAttrs requires the Task identifiers and the Worker identity on s.
func assertTaskAttrs(t *testing.T, d *Daemon, s sdktrace.ReadOnlySpan, attempt int64) {
	t.Helper()
	a := attrsOf(s)
	if a[tracing.KeyWorkflowID].AsString() != traceWorkflowID || a[tracing.KeyTaskID].AsString() != "task-1" ||
		a[tracing.KeyAttempt].AsInt64() != attempt || a[tracing.KeyWorkerID].AsString() != d.workerIdentity {
		t.Errorf("%q attributes = %v", s.Name(), a)
	}
}

func outcomeOf(s sdktrace.ReadOnlySpan) string { return attrsOf(s)[tracing.KeyOutcome].AsString() }

// spanSecretText is everything a span exposes as text.
func spanSecretText(s sdktrace.ReadOnlySpan) string {
	var b strings.Builder
	b.WriteString(s.Name() + "|" + s.Status().Description)
	for _, kv := range s.Attributes() {
		b.WriteString("|" + string(kv.Key) + "=" + kv.Value.String())
	}
	for _, e := range s.Events() {
		b.WriteString("|" + e.Name)
	}
	for _, l := range s.Links() {
		for _, kv := range l.Attributes {
			b.WriteString("|" + string(kv.Key) + "=" + kv.Value.String())
		}
	}
	for _, kv := range s.Resource().Attributes() {
		b.WriteString("|" + string(kv.Key) + "=" + kv.Value.String())
	}
	return b.String()
}

// ---------------------------------------------------------------------------
// Claim spans.
// ---------------------------------------------------------------------------

// newClaimTracingDaemon is an Initialized Daemon on fake pools whose claimed Tasks are handed to a
// step that returns at once without an execution, so no commit follows.
func newClaimTracingDaemon(t *testing.T) (*testDaemon, *claimFakeConnector, *tracetest.SpanRecorder) {
	t.Helper()
	pools, mainConn, _ := newHeartbeatFakePools(t)
	td := newTestDaemon(t, pools)
	rec := useRecorder(t, td)
	td.d.newHeartbeatTicker = newFakeRetryTimers().factory
	td.d.handleClaimedTask = func(context.Context, claimedTask) (executionResult, bool) { return executionResult{}, false }
	return td, mainConn, rec
}

func TestTracing_ClaimClaimed(t *testing.T) {
	for _, source := range []triggerSource{triggerWake, triggerSweep} {
		t.Run(string(source), func(t *testing.T) {
			td, mainConn, rec := newClaimTracingDaemon(t)
			var during time.Time
			mainConn.respond = func(int) claimResponse {
				r := claimedRow(`{}`, "lease-token-1", 2)
				r.hook = func(context.Context) { during = time.Now() }
				return r
			}
			before := time.Now()
			td.d.claimOneTask(t.Context(), source)
			after := time.Now()

			s := oneSpanNamed(t, rec, tracing.SpanTaskClaim)
			assertUnderRoot(t, s)
			assertTaskAttrs(t, td.d, s, 2)
			a := attrsOf(s)
			if a[tracing.KeyTrigger].AsString() != string(source) || outcomeOf(s) != string(claimOutcomeClaimed) {
				t.Errorf("attributes = %v", a)
			}
			if s.Status().Code != codes.Unset || s.SpanKind() != trace.SpanKindInternal {
				t.Errorf("status = %v kind = %v", s.Status(), s.SpanKind())
			}
			if s.StartTime().Before(before) || s.StartTime().After(during) || s.EndTime().Before(during) || s.EndTime().After(after) {
				t.Errorf("span [%v, %v] is not the claim's [%v .. %v .. %v]", s.StartTime(), s.EndTime(), before, during, after)
			}
			if td.logs.countMessage("worker claim attempt") != 1 {
				t.Error("claim attempt log entry changed")
			}
		})
	}
}

func TestTracing_ClaimOtherOutcomes(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(td *testDaemon, c *claimFakeConnector)
		cancel  bool
		outcome claimOutcome
		isError bool
	}{
		{"none", func(*testDaemon, *claimFakeConnector) {}, false, claimOutcomeNone, false},
		{"stopped", func(td *testDaemon, _ *claimFakeConnector) { td.d.readClaimGate = func() bool { return false } }, false, claimOutcomeStopped, false},
		{"failed", func(_ *testDaemon, c *claimFakeConnector) {
			c.respond = func(int) claimResponse { return claimResponse{err: errClaimBroke} }
		}, false, claimOutcomeFailed, true},
		{"failed after the attempt context ended", func(*testDaemon, *claimFakeConnector) {}, true, claimOutcomeFailed, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			td, mainConn, rec := newClaimTracingDaemon(t)
			mainConn.respond = func(int) claimResponse { return claimResponse{} }
			tc.setup(td, mainConn)
			ctx, cancel := context.WithCancel(t.Context())
			if tc.cancel {
				cancel()
			}
			defer cancel()
			td.d.claimOneTask(ctx, triggerSweep)

			s := oneSpanNamed(t, rec, tracing.SpanTaskClaim)
			if s.Parent().IsValid() {
				t.Errorf("parent = %v, want a root", s.Parent())
			}
			a := attrsOf(s)
			for _, k := range []attribute.Key{tracing.KeyWorkflowID, tracing.KeyTaskID, tracing.KeyAttempt} {
				if _, ok := a[k]; ok {
					t.Errorf("unclaimed span has %s", k)
				}
			}
			if outcomeOf(s) != string(tc.outcome) || a[tracing.KeyWorkerID].AsString() != td.d.workerIdentity ||
				a[tracing.KeyTrigger].AsString() != string(triggerSweep) {
				t.Errorf("attributes = %v", a)
			}
			switch {
			case tc.isError && (s.Status().Code != codes.Error || !strings.Contains(s.Status().Description, "claim broke")):
				t.Errorf("status = %+v, want error with the redacted cause", s.Status())
			case !tc.isError && s.Status().Code != codes.Unset:
				t.Errorf("status = %+v, want unset", s.Status())
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Renewal spans.
// ---------------------------------------------------------------------------

func newRenewalTracingHarness(t *testing.T) (*wiringHarness, *tracetest.SpanRecorder) {
	t.Helper()
	h := newWiringHarness(t)
	h.mainConn.respond = func(int) claimResponse { return claimedRow(`{"k":"v"}`, "lease-token-1", 1) }
	return h, useRecorder(t, h.td)
}

func assertRenewalSpan(t *testing.T, d *Daemon, s sdktrace.ReadOnlySpan, outcome renewalOutcome) {
	t.Helper()
	assertUnderRoot(t, s)
	assertTaskAttrs(t, d, s, 1)
	if outcomeOf(s) != string(outcome) {
		t.Errorf("renewal outcome = %q, want %q", outcomeOf(s), outcome)
	}
}

func TestTracing_RenewalRenewed(t *testing.T) {
	h, rec := newRenewalTracingHarness(t)
	cancel, result := h.startClaimed(t)
	h.tick(t, 1)
	h.tick(t, 2)
	// Releasing the step ends the lease; renewal 2 must have finished first, or its span records
	// the cancellation instead of the renewal.
	waitForEndedSpans(t, rec, tracing.SpanLeaseRenewal, 2)
	close(h.step.release)
	stopAndRequireNil(t, cancel, result)
	spans := spansNamed(rec, tracing.SpanLeaseRenewal)
	if len(spans) != 2 {
		t.Fatalf("%d renewal spans, want 2", len(spans))
	}
	for _, s := range spans {
		assertRenewalSpan(t, h.td.d, s, renewalRenewed)
		if s.Status().Code != codes.Unset {
			t.Errorf("status = %v", s.Status())
		}
	}
}

func TestTracing_RenewalLeaseLostAndFailed(t *testing.T) {
	cases := []struct {
		name    string
		resp    renewalResponse
		outcome renewalOutcome
		isError bool
	}{
		{"lease lost", renewalResponse{rowsAffected: 0}, renewalLeaseLost, false},
		{"failed", renewalResponse{err: errRenewalBroke}, renewalFailed, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, rec := newRenewalTracingHarness(t)
			answerRenewal(h.heartbeatConn, 1, tc.resp)
			cancel, result := h.startClaimed(t)
			h.tick(t, 1)
			<-h.step.exited
			stopAndRequireNil(t, cancel, result)
			s := oneSpanNamed(t, rec, tracing.SpanLeaseRenewal)
			assertRenewalSpan(t, h.td.d, s, tc.outcome)
			switch {
			case tc.isError && (s.Status().Code != codes.Error || !strings.Contains(s.Status().Description, "renewal broke")):
				t.Errorf("status = %+v", s.Status())
			case !tc.isError && s.Status().Code != codes.Unset:
				t.Errorf("status = %+v", s.Status())
			}
		})
	}
}

func TestTracing_RenewalCancelled(t *testing.T) {
	h, rec := newRenewalTracingHarness(t)
	cancel, result := h.startClaimed(t)
	h.tickInFlight(t, 1)
	close(h.step.release)
	stopAndRequireNil(t, cancel, result)
	s := oneSpanNamed(t, rec, tracing.SpanLeaseRenewal)
	assertRenewalSpan(t, h.td.d, s, renewalCancelled)
	if s.Status().Code != codes.Unset {
		t.Errorf("status = %+v", s.Status())
	}
}

// ---------------------------------------------------------------------------
// Execution spans.
// ---------------------------------------------------------------------------

func newExecTracingHarness(t *testing.T, payload string, respond func(int, *http.Request) scriptedAnswer) (*executionHarness, *tracetest.SpanRecorder) {
	t.Helper()
	h := newExecutionHarness(t, payload, "lease-token-1", respond)
	h.mainConn.respond = func(int) claimResponse { return claimedRow(payload, "lease-token-1", 1) }
	return h, useRecorder(t, h.td)
}

// runAttempt runs one sweep's attempt to completion and stops the Daemon.
func (h *executionHarness) runAttempt(t *testing.T) {
	t.Helper()
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	<-attemptReturned
	stopAndRequireNil(t, cancel, result)
}

func TestTracing_ExecutionOutcomes(t *testing.T) {
	cases := []struct {
		name       string
		payload    string
		respond    func(int, *http.Request) scriptedAnswer
		outcome    executionOutcome
		statusCode int64
		isError    bool
	}{
		{"success", wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")), executionSucceeded, 200, false},
		{"permanent failure", wiringWebhookPayload, alwaysReply(reply(http.StatusBadRequest, "no")), executionPermanentFailure, 400, true},
		{"transient failure", wiringWebhookPayload, alwaysReply(reply(http.StatusBadGateway, "later")), executionTransientFailure, 502, true},
		{"empty payload", `{}`, alwaysReply(reply(http.StatusOK, "unused")), executionSucceeded, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, rec := newExecTracingHarness(t, tc.payload, tc.respond)
			h.runAttempt(t)
			s := oneSpanNamed(t, rec, tracing.SpanWebhookExecution)
			assertUnderRoot(t, s)
			assertTaskAttrs(t, h.td.d, s, 1)
			if s.SpanKind() != trace.SpanKindClient {
				t.Errorf("kind = %v", s.SpanKind())
			}
			entry := awaitExecutionEntry(t, h.td.logs)
			a := attrsOf(s)
			if outcomeOf(s) != string(tc.outcome) || a[tracing.KeyWebhookTries].AsInt64() != entry.attrs["tries"] {
				t.Errorf("attributes = %v, log = %v", a, entry.attrs)
			}
			code, hasCode := a[semconv.HTTPResponseStatusCodeKey]
			if hasCode != (tc.statusCode != 0) || (hasCode && code.AsInt64() != tc.statusCode) {
				t.Errorf("status code attribute = %v (present %v), want %d", code.String(), hasCode, tc.statusCode)
			}
			if tc.payload == `{}` && a[tracing.KeyWebhookTries].AsInt64() != 0 {
				t.Errorf("empty payload tries = %d", a[tracing.KeyWebhookTries].AsInt64())
			}
			switch {
			case tc.isError && (s.Status().Code != codes.Error || s.Status().Description != entry.attrs["error"]):
				t.Errorf("status = %+v, want error with the logged redacted reason %q", s.Status(), entry.attrs["error"])
			case !tc.isError && s.Status().Code != codes.Unset:
				t.Errorf("status = %+v", s.Status())
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Commit and DAG evaluation spans.
// ---------------------------------------------------------------------------

func newCommitTracingHarness(t *testing.T, respond func(int, *http.Request) scriptedAnswer, attempt int64) (*commitHarness, *tracetest.SpanRecorder) {
	t.Helper()
	h := newCommitHarness(t, wiringWebhookPayload, respond)
	h.mainConn.respond = func(int) claimResponse { return claimedRow(wiringWebhookPayload, "lease-token-1", attempt) }
	return h, useRecorder(t, h.td)
}

// assertCommitSpan requires the commit span's path and outcome, and error status (with the redacted
// cause) only for failed.
func assertCommitSpan(t *testing.T, commit sdktrace.ReadOnlySpan, path string, outcome commitOutcome) {
	t.Helper()
	if got := attrsOf(commit)[tracing.KeyCommitPath].AsString(); got != path || outcomeOf(commit) != string(outcome) {
		t.Errorf("path = %q outcome = %q", got, outcomeOf(commit))
	}
	switch {
	case outcome == commitFailed && (commit.Status().Code != codes.Error || !strings.Contains(commit.Status().Description, errCommitFakeUnrelated.Error())):
		t.Errorf("failed commit status = %+v", commit.Status())
	case outcome != commitFailed && commit.Status().Code != codes.Unset:
		t.Errorf("status = %+v", commit.Status())
	}
}

// assertDAGSpan requires the DAG span to be the commit span's child with the evaluation kind,
// one changed Task, the Workflow and Task identifiers, the Worker identity, no attempt, the
// Workflow-succeeded flag only for a success evaluation, and an unset status.
func assertDAGSpan(t *testing.T, dag, commit sdktrace.ReadOnlySpan, kind, workerIdentity string) {
	t.Helper()
	if !dag.Parent().Equal(commit.SpanContext()) {
		t.Errorf("DAG parent = %v, want the commit span", dag.Parent())
	}
	a := attrsOf(dag)
	if a[tracing.KeyEvaluationKind].AsString() != kind || a[tracing.KeyTasksChanged].AsInt64() != 1 ||
		a[tracing.KeyWorkflowID].AsString() != traceWorkflowID || a[tracing.KeyTaskID].AsString() != "task-1" ||
		a[tracing.KeyWorkerID].AsString() != workerIdentity {
		t.Errorf("DAG attributes = %v", a)
	}
	if _, ok := a[tracing.KeyAttempt]; ok {
		t.Error("DAG span has cronos.attempt")
	}
	succeeded, ok := a[tracing.KeyWorkflowSucceeded]
	if (kind == tracing.EvaluationSuccess) != ok || (ok && !succeeded.AsBool()) {
		t.Errorf("workflow.succeeded = %v (present %v)", succeeded.String(), ok)
	}
	if dag.Status().Code != codes.Unset {
		t.Errorf("DAG status = %+v", dag.Status())
	}
}

func TestTracing_CommitAndDAGEvaluation(t *testing.T) {
	paths := []struct {
		name    string
		respond func(int, *http.Request) scriptedAnswer
		attempt int64
		path    string
		dagKind string
	}{
		{"success", alwaysReply(reply(http.StatusOK, "ok")), 1, tracing.CommitPathSuccess, tracing.EvaluationSuccess},
		{"retry", alwaysReply(reply(http.StatusBadGateway, "x")), 1, tracing.CommitPathRetry, ""},
		{"terminal", alwaysReply(reply(http.StatusBadGateway, "x")), 3, tracing.CommitPathTerminal, tracing.EvaluationFailure},
	}
	outcomes := []struct {
		outcome commitOutcome
		respond func(call int, query string) commitResponse
	}{
		{commitCommitted, nil},
		{commitRejected, func(call int, _ string) commitResponse {
			if call == 1 {
				return commitResponse{rowsAffected: 0}
			}
			return commitResponse{rowsAffected: 1}
		}},
		{commitFailed, func(call int, _ string) commitResponse {
			if call == 1 {
				return commitResponse{err: errCommitFakeUnrelated}
			}
			return commitResponse{rowsAffected: 1}
		}},
	}
	for _, p := range paths {
		for _, o := range outcomes {
			t.Run(p.name+"/"+string(o.outcome), func(t *testing.T) {
				h, rec := newCommitTracingHarness(t, p.respond, p.attempt)
				if o.respond != nil {
					h.heartbeatConn.setCommitRespond(o.respond)
				}
				h.runOnce(t)
				commit := oneSpanNamed(t, rec, tracing.SpanTaskCommit)
				assertUnderRoot(t, commit)
				assertTaskAttrs(t, h.td.d, commit, p.attempt)
				assertCommitSpan(t, commit, p.path, o.outcome)

				dags := spansNamed(rec, tracing.SpanDAGEvaluation)
				wantDAG := p.dagKind != "" && o.outcome == commitCommitted
				if len(dags) != map[bool]int{true: 1, false: 0}[wantDAG] {
					t.Fatalf("%d DAG spans, want DAG=%v", len(dags), wantDAG)
				}
				if !wantDAG {
					return
				}
				assertDAGSpan(t, dags[0], commit, p.dagKind, h.td.d.workerIdentity)
			})
		}
	}
}

func TestTracing_DAGEvaluationError(t *testing.T) {
	h, rec := newCommitTracingHarness(t, alwaysReply(reply(http.StatusOK, "ok")), 1)
	h.heartbeatConn.setCommitRespond(func(_ int, q string) commitResponse {
		if q == eligibilityStatement {
			return commitResponse{err: errCommitFakeUnrelated}
		}
		return commitResponse{rowsAffected: 1}
	})
	h.runOnce(t)
	dag := oneSpanNamed(t, rec, tracing.SpanDAGEvaluation)
	if dag.Status().Code != codes.Error || dag.Status().Description != dagEvaluationFailed {
		t.Errorf("DAG status = %+v, want %q", dag.Status(), dagEvaluationFailed)
	}
	commit := oneSpanNamed(t, rec, tracing.SpanTaskCommit)
	if commit.Status().Code != codes.Error || outcomeOf(commit) != string(commitFailed) {
		t.Errorf("commit = %q %+v", outcomeOf(commit), commit.Status())
	}
}

// TestTracing_ShutdownNotError: the drain bound cancels the attempt during the DAG evaluation;
// neither the commit span nor the DAG span is an error, and nothing else is either.
func TestTracing_ShutdownNotError(t *testing.T) {
	h, rec := newCommitTracingHarness(t, alwaysReply(reply(http.StatusOK, "ok")), 1)
	h.heartbeatConn.setCommitRespond(blockInStatement(eligibilityStatement))
	cancel, result := h.start(t)
	h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == 3 })
	cancel()
	<-h.td.drain.created
	h.td.drain.fire()
	assertDeadlineError(t, <-result)

	if outcomeOf(oneSpanNamed(t, rec, tracing.SpanTaskCommit)) != string(commitFailed) {
		t.Error("commit did not fail")
	}
	oneSpanNamed(t, rec, tracing.SpanDAGEvaluation)
	for _, s := range rec.Ended() {
		if s.Status().Code == codes.Error {
			t.Errorf("%q has error status %q on the drain's own cancellation", s.Name(), s.Status().Description)
		}
	}
}

// ---------------------------------------------------------------------------
// Cross-span properties.
// ---------------------------------------------------------------------------

// TestTracing_AbandonedAttempt: an execution ended by Lease loss or a failed renewal commits
// nothing, so the attempt has claim, renewal and execution spans only.
func TestTracing_AbandonedAttempt(t *testing.T) {
	cases := []struct {
		name      string
		renewal   renewalResponse
		wantCause error
	}{
		{"lease lost", renewalResponse{rowsAffected: 0}, errLeaseLost},
		{"heartbeat failed", renewalResponse{err: errRenewalBroke}, errHeartbeatFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu    sync.Mutex
				cause error
			)
			h, rec := newExecTracingHarness(t, wiringWebhookPayload, func(_ int, r *http.Request) scriptedAnswer {
				<-r.Context().Done()
				mu.Lock()
				cause = context.Cause(r.Context())
				mu.Unlock()
				return scriptedAnswer{block: true}
			})
			answerRenewal(h.heartbeatConn, 1, tc.renewal)
			attemptReturned := h.wrapAttempt()
			cancel, result := h.start(t)
			h.transport.waitForRequests(t, 1)
			h.tickers.waitCreated(t, 1)
			h.tickers.fire()
			<-attemptReturned
			stopAndRequireNil(t, cancel, result)

			mu.Lock()
			gotCause := cause
			mu.Unlock()
			if !errors.Is(gotCause, tc.wantCause) {
				t.Errorf("request context cause = %v, want %v", gotCause, tc.wantCause)
			}
			got := map[string]int{}
			for _, s := range rec.Ended() {
				got[s.Name()]++
			}
			want := map[string]int{tracing.SpanTaskClaim: 1, tracing.SpanLeaseRenewal: 1, tracing.SpanWebhookExecution: 1}
			if !maps.Equal(got, want) {
				t.Errorf("spans = %v, want %v", got, want)
			}
			if outcomeOf(oneSpanNamed(t, rec, tracing.SpanWebhookExecution)) != string(executionCancelled) {
				t.Error("execution not cancelled")
			}
		})
	}
}

// activeSpans records, per operation, the span context active on the context it received.
type activeSpans struct {
	mu   sync.Mutex
	seen map[string][]trace.SpanContext
}

func newActiveSpans() *activeSpans { return &activeSpans{seen: map[string][]trace.SpanContext{}} }

func (a *activeSpans) record(ctx context.Context, op string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.seen[op] = append(a.seen[op], trace.SpanFromContext(ctx).SpanContext())
}

func (a *activeSpans) get(op string) []trace.SpanContext {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]trace.SpanContext(nil), a.seen[op]...)
}

// runFullSuccess runs one successful attempt with one renewal while the webhook is held, recording
// the active span on the renewal, the transport, BeginTx and each commit statement.
func runFullSuccess(t *testing.T) (*commitHarness, *tracetest.SpanRecorder, *activeSpans) {
	t.Helper()
	active := newActiveSpans()
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	held := heldReply(release, reply(http.StatusOK, "ok"))
	h, rec := newCommitTracingHarness(t, func(try int, r *http.Request) scriptedAnswer {
		active.record(r.Context(), "transport")
		return held(try, r)
	}, 1)
	h.heartbeatConn.setRespond(func(int) renewalResponse {
		return renewalResponse{rowsAffected: 1, hook: func(ctx context.Context) { active.record(ctx, "renewal") }}
	})
	h.heartbeatConn.beginHook = func(ctx context.Context) { active.record(ctx, "begin") }
	h.heartbeatConn.setCommitRespond(func(_ int, q string) commitResponse {
		return commitResponse{rowsAffected: 1, hook: func(ctx context.Context) { active.record(ctx, q) }}
	})
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	h.transport.waitForRequests(t, 1)
	h.tick(t, 1)
	once.Do(func() { close(release) })
	<-attemptReturned
	stopAndRequireNil(t, cancel, result)
	return h, rec, active
}

func TestTracing_WorkerIdentityOnEveryWorkerSpan(t *testing.T) {
	h, rec, _ := runFullSuccess(t)
	names := map[string]bool{}
	for _, s := range rec.Ended() {
		names[s.Name()] = true
		if got := attrsOf(s)[tracing.KeyWorkerID].AsString(); got != h.td.d.workerIdentity {
			t.Errorf("%q cronos.worker_id = %q, want %q", s.Name(), got, h.td.d.workerIdentity)
		}
	}
	for _, n := range []string{tracing.SpanTaskClaim, tracing.SpanLeaseRenewal, tracing.SpanWebhookExecution, tracing.SpanTaskCommit, tracing.SpanDAGEvaluation} {
		if !names[n] {
			t.Errorf("no %q span recorded", n)
		}
	}
}

func TestTracing_ActiveSpanOnOperationContexts(t *testing.T) {
	_, rec, active := runFullSuccess(t)
	expect := func(op string, span sdktrace.ReadOnlySpan) {
		t.Helper()
		seen := active.get(op)
		if len(seen) == 0 {
			t.Errorf("%s: no call recorded", op)
			return
		}
		for _, sc := range seen {
			if !sc.Equal(span.SpanContext()) {
				t.Errorf("%s saw span %v, want %q %v", op, sc, span.Name(), span.SpanContext())
			}
		}
	}
	expect("renewal", oneSpanNamed(t, rec, tracing.SpanLeaseRenewal))
	expect("transport", oneSpanNamed(t, rec, tracing.SpanWebhookExecution))
	commit := oneSpanNamed(t, rec, tracing.SpanTaskCommit)
	expect("begin", commit)
	expect(successCommitStatement, commit)
	dag := oneSpanNamed(t, rec, tracing.SpanDAGEvaluation)
	for _, q := range evaluationStatements {
		expect(q, dag)
	}
	if !dag.Parent().Equal(commit.SpanContext()) {
		t.Error("DAG span is not the commit span's child")
	}
}

func TestTracing_WebhookHeadersUnchanged(t *testing.T) {
	headersWith := func(record bool) http.Header {
		h := newCommitHarness(t, wiringWebhookPayload, alwaysReply(reply(http.StatusOK, "ok")))
		h.mainConn.respond = func(int) claimResponse { return claimedRow(wiringWebhookPayload, "lease-token-1", 1) }
		if record {
			useRecorder(t, h.td)
		}
		h.runOnce(t)
		reqs := h.transport.requests()
		if len(reqs) != 1 {
			t.Fatalf("%d requests, want 1", len(reqs))
		}
		return reqs[0].header
	}
	plain, traced := headersWith(false), headersWith(true)
	if !maps.EqualFunc(plain, traced, func(a, b []string) bool { return strings.Join(a, "\x00") == strings.Join(b, "\x00") }) {
		t.Errorf("headers with tracing %v, without %v", traced, plain)
	}
	for _, k := range []string{"Traceparent", "Tracestate", "Baggage"} {
		if _, ok := traced[k]; ok {
			t.Errorf("webhook request carries %s", k)
		}
	}
}

func TestTracing_NoSecrets(t *testing.T) {
	const (
		urlSentinel     = "sentinel-url.test"
		headerName      = "X-Sentinel-Header-Name"
		headerValue     = "SENTINEL-HEADER-VALUE"
		payloadSentinel = "SENTINEL-PAYLOAD"
		bodySentinel    = "SENTINEL-RESPONSE-BODY"
		tokenSentinel   = "SENTINEL-LEASE-TOKEN"
	)
	payload := `{"url":"http://` + urlSentinel + `/hook","headers":{"` + headerName + `":"` + headerValue +
		`"},"body":{"secret":"` + payloadSentinel + `"}}`
	sentinels := []string{urlSentinel, strings.ToLower(headerName), headerName, headerValue, payloadSentinel, bodySentinel, tokenSentinel}

	scenarios := []struct {
		name    string
		respond func(int, *http.Request) scriptedAnswer
		attempt int64
	}{
		// A network error (whose raw text names the URL), then a 5xx with a sentinel body: transient.
		{"failure", replySequence(networkFailure(), reply(http.StatusBadGateway, bodySentinel)), 3},
		{"success", alwaysReply(reply(http.StatusOK, bodySentinel)), 1},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			h := newCommitHarness(t, payload, sc.respond)
			h.mainConn.respond = func(int) claimResponse { return claimedRow(payload, tokenSentinel, sc.attempt) }
			rec := useRecorder(t, h.td)
			h.runOnce(t)
			if len(spansNamed(rec, tracing.SpanDAGEvaluation)) != 1 {
				t.Fatalf("spans = %v, want a DAG evaluation", spanNames(rec))
			}
			for _, s := range rec.Ended() {
				text := spanSecretText(s)
				for _, sentinel := range sentinels {
					if strings.Contains(text, sentinel) {
						t.Errorf("%q carries %q: %s", s.Name(), sentinel, text)
					}
				}
			}
			exec := oneSpanNamed(t, rec, tracing.SpanWebhookExecution)
			entry := awaitExecutionEntry(t, h.td.logs)
			if errText, _ := entry.attrs["error"].(string); exec.Status().Description != errText {
				t.Errorf("execution description %q, want the redacted reason %q", exec.Status().Description, errText)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TC-157: export never blocks the engine.
// ---------------------------------------------------------------------------

// blockingExporter blocks every export until release is closed or the export's context ends.
type blockingExporter struct {
	entered   chan struct{}
	enterOnce sync.Once
	release   chan struct{}
	returned  atomic.Int32
}

func (e *blockingExporter) ExportSpans(ctx context.Context, _ []sdktrace.ReadOnlySpan) error {
	e.enterOnce.Do(func() { close(e.entered) })
	defer e.returned.Add(1)
	select {
	case <-e.release:
		return nil
	case <-ctx.Done():
		return ctx.Err() //nolint:wrapcheck // test exporter
	}
}

func (*blockingExporter) Shutdown(context.Context) error { return nil }

func TestTracing_ExportNeverBlocks(t *testing.T) {
	exp := &blockingExporter{entered: make(chan struct{}), release: make(chan struct{})}
	tp := tracing.NewTracerProvider("cronos-test", "worker",
		sdktrace.WithBatcher(exp, sdktrace.WithMaxExportBatchSize(1), sdktrace.WithMaxQueueSize(1)))
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(exp.release) })
		_ = tp.Shutdown(context.Background())
	})
	_, priming := tp.Tracer(tracing.ScopeName).Start(context.Background(), "priming")
	priming.End()
	select {
	case <-exp.entered:
	case <-time.After(waitBound):
		t.Fatal("exporter never entered ExportSpans")
	}

	webhookRelease := make(chan struct{})
	var webhookOnce sync.Once
	t.Cleanup(func() { webhookOnce.Do(func() { close(webhookRelease) }) })
	h := newCommitHarness(t, wiringWebhookPayload, heldReply(webhookRelease, reply(http.StatusOK, "ok")))
	h.mainConn.respond = func(int) claimResponse { return claimedRow(wiringWebhookPayload, "lease-token-1", 1) }
	h.td.d.tracer = tp.Tracer(tracing.ScopeName)

	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	h.transport.waitForRequests(t, 1)
	h.tick(t, 1)
	h.tick(t, 2)
	webhookOnce.Do(func() { close(webhookRelease) })
	select {
	case <-attemptReturned:
	case <-time.After(waitBound):
		t.Fatal("attempt blocked while export was blocked")
	}
	stopAndRequireNil(t, cancel, result)

	if c := h.heartbeatConn.counts(); c.commits != 1 {
		t.Errorf("COMMIT count = %d, want 1", c.commits)
	}
	if n := h.heartbeatConn.countStatement(workflowCompletionStatement); n != 1 {
		t.Errorf("Workflow completion statements = %d, want 1", n)
	}
	if n := h.heartbeatConn.countStatement(renewalStatement); n != 2 {
		t.Errorf("renewals = %d, want 2", n)
	}
	if n := exp.returned.Load(); n != 0 {
		t.Errorf("%d exports returned before release", n)
	}
	select {
	case <-exp.release:
		t.Error("release closed early")
	default:
	}
}
