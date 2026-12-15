package worker

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"cronos/internal/logging"
	"cronos/internal/tracing"
)

// ---------------------------------------------------------------------------
// TC-164 (Worker half): each Worker outcome entry for a claimed Task carries its Workflow's
// trace_id and the span_id of the operation span it reports; unclaimed attempts carry neither;
// every FR-007a suppression rule is unchanged (S-25 FR-005, FR-007..FR-007b). The Daemon logs
// through the S-12 recording handler wrapped by logging.NewHandler, so the two fields reach the
// recorded entries as pre-bound attributes.
// ---------------------------------------------------------------------------

var spanIDHex = regexp.MustCompile(`^[0-9a-f]{16}$`)

// useCorrelatingLogger makes td's Daemon log into td.logs through logging.NewHandler. Call it
// before Run starts.
func useCorrelatingLogger(td *testDaemon) {
	td.d.logger = slog.New(logging.NewHandler(&recordingHandler{store: td.logs}))
}

// entryTraceID returns e's trace_id attribute, if any.
func entryTraceID(e recordedEntry) (string, bool) {
	s, ok := e.attrs["trace_id"].(string)
	return s, ok
}

// entrySpanID returns e's span_id attribute, if any.
func entrySpanID(e recordedEntry) (string, bool) {
	s, ok := e.attrs["span_id"].(string)
	return s, ok
}

// traceWorkflowRoot is the span context of the trace Workflow's derived root, through tracing's
// own derivation.
func traceWorkflowRoot() trace.SpanContext {
	return trace.SpanContextFromContext(tracing.WorkflowParent(context.Background(), traceWorkflowID))
}

// spanNamed returns the one recorded span named name for the fakes' task-1 at attempt.
func spanNamed(t *testing.T, rec *tracetest.SpanRecorder, name string, attempt int64) sdktrace.ReadOnlySpan {
	t.Helper()
	const taskID = "task-1"
	var found []sdktrace.ReadOnlySpan
	for _, s := range spansNamed(rec, name) {
		a := attrsOf(s)
		if a[tracing.KeyTaskID].AsString() == taskID && a[tracing.KeyAttempt].AsInt64() == attempt {
			found = append(found, s)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d %q spans for %s attempt %d, want 1 (all: %v)", len(found), name, taskID, attempt, spanNames(rec))
	}
	return found[0]
}

// entriesWithMsg returns the recorded entries with msg, in order.
func entriesWithMsg(logs *logStore, msg string) []recordedEntry {
	var out []recordedEntry
	for _, e := range logs.snapshot() {
		if e.msg == msg {
			out = append(out, e)
		}
	}
	return out
}

// onlyEntry requires exactly one entry with msg and returns it.
func onlyEntry(t *testing.T, logs *logStore, msg string) recordedEntry {
	t.Helper()
	es := entriesWithMsg(logs, msg)
	if len(es) != 1 {
		t.Fatalf("%d %q entries, want 1: %+v", len(es), msg, es)
	}
	return es[0]
}

// assertEntrySpan requires e to carry the trace Workflow's trace ID and exactly span's span ID.
func assertEntrySpan(t *testing.T, e recordedEntry, span trace.SpanID) {
	t.Helper()
	tid, tok := entryTraceID(e)
	sid, sok := entrySpanID(e)
	if !tok || !sok || tid != traceWorkflowRoot().TraceID().String() || sid != span.String() {
		t.Errorf("%q trace_id=%q span_id=%q, want %s/%s", e.msg, tid, sid, traceWorkflowRoot().TraceID().String(), span)
	}
}

// assertEntryUncorrelated requires e to carry neither field.
func assertEntryUncorrelated(t *testing.T, e recordedEntry) {
	t.Helper()
	_, tok := entryTraceID(e)
	_, sok := entrySpanID(e)
	if tok || sok {
		t.Errorf("%q carries correlation fields: %v", e.msg, e.attrs)
	}
}

// rootSpanID is the trace Workflow's derived root span ID.
func rootSpanID() trace.SpanID { return traceWorkflowRoot().SpanID() }

// ---------------------------------------------------------------------------
// Claim (cases 1-3, 15).
// ---------------------------------------------------------------------------

// Case 1: a claimed attempt's entry carries the task claim span.
func TestLogCorrelation_ClaimClaimed(t *testing.T) {
	td, mainConn, rec := newClaimTracingDaemon(t)
	useCorrelatingLogger(td)
	mainConn.respond = func(int) claimResponse { return claimedRow(`{}`, "lease-token-1", 2) }
	td.d.claimOneTask(t.Context(), triggerSweep)

	s := spanNamed(t, rec, tracing.SpanTaskClaim, 2)
	assertUnderRoot(t, s)
	assertTaskAttrs(t, td.d, s, 2)
	if outcomeOf(s) != string(claimOutcomeClaimed) || s.Status().Code != codes.Unset {
		t.Errorf("claim span outcome %q status %+v", outcomeOf(s), s.Status())
	}
	e := onlyEntry(t, td.logs, msgClaimAttempt)
	if e.attrs["outcome"] != any(string(claimOutcomeClaimed)) || e.attrs["task_id"] != any("task-1") {
		t.Errorf("claim attempt entry %v", e.attrs)
	}
	assertEntrySpan(t, e, s.SpanContext().SpanID())
}

// Cases 2-3: unclaimed attempts write uncorrelated entries, and a claim cancelled by its own
// context still writes no warning.
func TestLogCorrelation_ClaimUnclaimed(t *testing.T) {
	cases := []struct {
		name     string
		setup    func(td *testDaemon, c *claimFakeConnector)
		cancel   bool
		outcome  claimOutcome
		warnings int
	}{
		{"none", func(*testDaemon, *claimFakeConnector) {}, false, claimOutcomeNone, 0},
		{"stopped", func(td *testDaemon, _ *claimFakeConnector) { td.d.readClaimGate = func() bool { return false } }, false, claimOutcomeStopped, 0},
		{"failed", func(_ *testDaemon, c *claimFakeConnector) {
			c.respond = func(int) claimResponse { return claimResponse{err: errClaimBroke} }
		}, false, claimOutcomeFailed, 1},
		{"cancelled by its own context", func(*testDaemon, *claimFakeConnector) {}, true, claimOutcomeFailed, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			td, mainConn, rec := newClaimTracingDaemon(t)
			useCorrelatingLogger(td)
			mainConn.respond = func(int) claimResponse { return claimResponse{} }
			tc.setup(td, mainConn)
			ctx, cancel := context.WithCancel(t.Context())
			if tc.cancel {
				cancel()
			}
			defer cancel()
			td.d.claimOneTask(ctx, triggerSweep)

			if s := oneSpanNamed(t, rec, tracing.SpanTaskClaim); s.Parent().IsValid() || outcomeOf(s) != string(tc.outcome) {
				t.Errorf("claim span parent %v outcome %q", s.Parent(), outcomeOf(s))
			}
			e := onlyEntry(t, td.logs, msgClaimAttempt)
			if e.attrs["outcome"] != any(string(tc.outcome)) {
				t.Errorf("claim attempt outcome %v, want %s", e.attrs["outcome"], tc.outcome)
			}
			assertEntryUncorrelated(t, e)
			warnings := entriesWithMsg(td.logs, msgClaimFailed)
			if len(warnings) != tc.warnings {
				t.Fatalf("%d %q entries, want %d", len(warnings), msgClaimFailed, tc.warnings)
			}
			for _, w := range warnings {
				assertEntryUncorrelated(t, w)
			}
		})
	}
}

// Case 15: with a noop tracer a claimed attempt carries the Workflow root and an unclaimed one
// carries nothing.
func TestLogCorrelation_NoopTracer(t *testing.T) {
	t.Run("claimed", func(t *testing.T) {
		td, mainConn, _ := newClaimTracingDaemon(t)
		td.d.tracer = noopTracer()
		useCorrelatingLogger(td)
		mainConn.respond = func(int) claimResponse { return claimedRow(`{}`, "lease-token-1", 1) }
		td.d.claimOneTask(t.Context(), triggerWake)
		assertEntrySpan(t, onlyEntry(t, td.logs, msgClaimAttempt), rootSpanID())
	})
	t.Run("none", func(t *testing.T) {
		td, mainConn, _ := newClaimTracingDaemon(t)
		td.d.tracer = noopTracer()
		useCorrelatingLogger(td)
		mainConn.respond = func(int) claimResponse { return claimResponse{} }
		td.d.claimOneTask(t.Context(), triggerWake)
		assertEntryUncorrelated(t, onlyEntry(t, td.logs, msgClaimAttempt))
	})
}

// ---------------------------------------------------------------------------
// Execution (cases 4-5).
// ---------------------------------------------------------------------------

func TestLogCorrelation_Execution(t *testing.T) {
	cases := []struct {
		name    string
		respond func(int, *http.Request) scriptedAnswer
		outcome executionOutcome
		msg     string
	}{
		{"success", alwaysReply(reply(http.StatusOK, "ok")), executionSucceeded, msgTaskExecuted},
		{"permanent failure", alwaysReply(reply(http.StatusBadRequest, "no")), executionPermanentFailure, msgTaskExecutionFailed},
		{"transient failure", alwaysReply(reply(http.StatusBadGateway, "later")), executionTransientFailure, msgTaskExecutionFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, rec := newExecTracingHarness(t, wiringWebhookPayload, tc.respond)
			useCorrelatingLogger(h.td)
			h.runAttempt(t)

			s := spanNamed(t, rec, tracing.SpanWebhookExecution, 1)
			assertUnderRoot(t, s)
			assertTaskAttrs(t, h.td.d, s, 1)
			wantCode := codes.Unset
			if tc.outcome != executionSucceeded {
				wantCode = codes.Error
			}
			if s.SpanKind() != trace.SpanKindClient || outcomeOf(s) != string(tc.outcome) || s.Status().Code != wantCode {
				t.Errorf("execution span kind %v outcome %q status %+v", s.SpanKind(), outcomeOf(s), s.Status())
			}
			e := awaitExecutionEntry(t, h.td.logs)
			if e.msg != tc.msg || e.attrs["outcome"] != any(string(tc.outcome)) {
				t.Errorf("execution entry %q %v", e.msg, e.attrs)
			}
			assertEntrySpan(t, e, s.SpanContext().SpanID())
		})
	}
}

// ---------------------------------------------------------------------------
// Heartbeat (cases 6-8).
// ---------------------------------------------------------------------------

// Case 6: the lease-lost warning carries the second renewal's span, not the first's.
func TestLogCorrelation_LeaseLostOnSecondRenewal(t *testing.T) {
	h, rec := newRenewalTracingHarness(t)
	useCorrelatingLogger(h.td)
	answerRenewal(h.heartbeatConn, 2, renewalResponse{rowsAffected: 0})
	cancel, result := h.startClaimed(t)
	h.tick(t, 1)
	h.tick(t, 2)
	<-h.step.exited
	stopAndRequireNil(t, cancel, result)

	spans := spansNamed(rec, tracing.SpanLeaseRenewal)
	if len(spans) != 2 {
		t.Fatalf("%d renewal spans, want 2", len(spans))
	}
	var renewed, lost sdktrace.ReadOnlySpan
	for _, s := range spans {
		switch outcomeOf(s) {
		case string(renewalRenewed):
			renewed = s
		case string(renewalLeaseLost):
			lost = s
		}
	}
	if renewed == nil || lost == nil {
		t.Fatalf("renewal outcomes %q/%q, want renewed and lease_lost", outcomeOf(spans[0]), outcomeOf(spans[1]))
	}
	assertRenewalSpan(t, h.td.d, lost, renewalLeaseLost)
	assertRenewalSpan(t, h.td.d, renewed, renewalRenewed)
	if lost.Status().Code != codes.Unset {
		t.Errorf("lease lost span status %+v", lost.Status())
	}
	e := onlyEntry(t, h.td.logs, msgLeaseLost)
	assertEntrySpan(t, e, lost.SpanContext().SpanID())
	if sid, _ := entrySpanID(e); sid == renewed.SpanContext().SpanID().String() {
		t.Error("lease lost entry carries the first renewal's span")
	}
}

// Case 7: the heartbeat-failed warning carries the failed renewal's span.
func TestLogCorrelation_HeartbeatFailed(t *testing.T) {
	h, rec := newRenewalTracingHarness(t)
	useCorrelatingLogger(h.td)
	answerRenewal(h.heartbeatConn, 1, renewalResponse{err: errRenewalBroke})
	cancel, result := h.startClaimed(t)
	h.tick(t, 1)
	<-h.step.exited
	stopAndRequireNil(t, cancel, result)

	s := oneSpanNamed(t, rec, tracing.SpanLeaseRenewal)
	assertRenewalSpan(t, h.td.d, s, renewalFailed)
	if s.Status().Code != codes.Error {
		t.Errorf("failed renewal status %+v", s.Status())
	}
	assertEntrySpan(t, onlyEntry(t, h.td.logs, msgHeartbeatFailed), s.SpanContext().SpanID())
}

// Case 8: once the heartbeat context has already ended with another cause, neither warning is
// written, even though endHeartbeat now receives the renewal span's context.
func TestLogCorrelation_HeartbeatAlreadyCancelled(t *testing.T) {
	t.Run("parent cancelled during renewal", func(t *testing.T) {
		h := newHeartbeatHarness(t)
		h.d.logger = slog.New(logging.NewHandler(&recordingHandler{store: h.logs}))
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		done := h.hold(ctx, t)
		h.tickInFlight(t, 1)
		cancel()
		<-done
		if n := h.heartbeatWarnings(); n != 0 {
			t.Errorf("%d heartbeat warnings, want 0", n)
		}
	})
	for _, tc := range []struct {
		name     string
		cause    error
		renewErr error
	}{
		{"lease lost", errLeaseLost, nil},
		{"heartbeat failed", errHeartbeatFailed, errRenewalBroke},
	} {
		t.Run("endHeartbeat after an earlier cause/"+tc.name, func(t *testing.T) {
			logger, logs := newRecordingLogger()
			d := New()
			d.logger = slog.New(logging.NewHandler(logger.Handler()))
			parent, cancelParent := context.WithCancel(t.Context())
			hbCtx, hbCancel := context.WithCancelCause(parent)
			defer hbCancel(nil)
			sc := testRenewalSpanContext()
			spanCtx := trace.ContextWithSpanContext(hbCtx, sc)
			cancelParent()
			hb := heartbeat{lease: lease{taskID: "task-1"}, cancel: hbCancel, workflowID: traceWorkflowID}
			d.endHeartbeat(spanCtx, hb, tc.cause, tc.renewErr)
			if !errors.Is(context.Cause(hbCtx), context.Canceled) {
				t.Errorf("cause = %v, want the parent's", context.Cause(hbCtx))
			}
			if n := len(logs.snapshot()); n != 0 {
				t.Errorf("%d entries, want 0: %+v", n, logs.snapshot())
			}
		})
	}
}

// testRenewalSpanContext is a valid span context in the trace Workflow's trace.
func testRenewalSpanContext() trace.SpanContext {
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceWorkflowRoot().TraceID(),
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
	})
}

// ---------------------------------------------------------------------------
// Commit (cases 9-14).
// ---------------------------------------------------------------------------

// Cases 9-11: committed, rejected and failed commits log on the task commit span; a warning and
// the commit entry carry the same span.
func TestLogCorrelation_Commit(t *testing.T) {
	paths := []struct {
		name    string
		respond func(int, *http.Request) scriptedAnswer
		attempt int64
		path    string
	}{
		{"success", alwaysReply(reply(http.StatusOK, "ok")), 1, tracing.CommitPathSuccess},
		{"retry", alwaysReply(reply(http.StatusBadGateway, "x")), 1, tracing.CommitPathRetry},
		{"terminal", alwaysReply(reply(http.StatusBadGateway, "x")), 3, tracing.CommitPathTerminal},
	}
	outcomes := []struct {
		outcome commitOutcome
		warning string
		respond func(call int, query string) commitResponse
	}{
		{commitCommitted, "", nil},
		{commitRejected, msgCommitRejected, func(call int, _ string) commitResponse {
			if call == 1 {
				return commitResponse{rowsAffected: 0}
			}
			return commitResponse{rowsAffected: 1}
		}},
		{commitFailed, msgCommitFailed, func(call int, _ string) commitResponse {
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
				useCorrelatingLogger(h.td)
				if o.respond != nil {
					h.heartbeatConn.setCommitRespond(o.respond)
				}
				h.runOnce(t)

				commit := spanNamed(t, rec, tracing.SpanTaskCommit, p.attempt)
				assertUnderRoot(t, commit)
				assertTaskAttrs(t, h.td.d, commit, p.attempt)
				assertCommitSpan(t, commit, p.path, o.outcome)
				e := onlyEntry(t, h.td.logs, msgTaskCommit)
				if e.attrs["outcome"] != any(string(o.outcome)) {
					t.Errorf("commit entry outcome %v, want %s", e.attrs["outcome"], o.outcome)
				}
				assertEntrySpan(t, e, commit.SpanContext().SpanID())
				if o.warning != "" {
					assertEntrySpan(t, onlyEntry(t, h.td.logs, o.warning), commit.SpanContext().SpanID())
				}
			})
		}
	}
}

// commitBlocksUntilDone makes the first commit statement block until its context ends, then fail.
func commitBlocksUntilDone(int, string) commitResponse {
	return commitResponse{err: errCommitFakeUnrelated, hook: func(ctx context.Context) { <-ctx.Done() }}
}

// Case 12: a commit-bound timeout, with the attempt context live, is still warned about, on the
// commit span.
func TestLogCorrelation_CommitBoundTimeoutStillWarns(t *testing.T) {
	h, rec := newCommitTracingHarness(t, alwaysReply(reply(http.StatusOK, "ok")), 1)
	useCorrelatingLogger(h.td)
	h.heartbeatConn.setCommitRespond(commitBlocksUntilDone)
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	h.commitBounds.waitCreated(t, 1)
	h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == 1 })
	h.commitBounds.expire(0)
	<-attemptReturned
	stopAndRequireNil(t, cancel, result)

	commit := spanNamed(t, rec, tracing.SpanTaskCommit, 1)
	assertUnderRoot(t, commit)
	if outcomeOf(commit) != string(commitFailed) || commit.Status().Code != codes.Error {
		t.Errorf("commit span outcome %q status %+v", outcomeOf(commit), commit.Status())
	}
	assertEntrySpan(t, onlyEntry(t, h.td.logs, msgCommitFailed), commit.SpanContext().SpanID())
	assertEntrySpan(t, onlyEntry(t, h.td.logs, msgTaskCommit), commit.SpanContext().SpanID())
}

// Case 13: the drain bound cancelling the attempt during the commit still suppresses the
// warning; the commit entry carries the commit span.
func TestLogCorrelation_DrainDuringCommitSuppressed(t *testing.T) {
	h, rec := newCommitTracingHarness(t, alwaysReply(reply(http.StatusOK, "ok")), 1)
	useCorrelatingLogger(h.td)
	h.heartbeatConn.setCommitRespond(commitBlocksUntilDone)
	cancel, result := h.start(t)
	h.heartbeatConn.changed.waitUntil(t, func() bool { return len(h.commitStatements()) == 1 })
	cancel()
	<-h.td.drain.created
	h.td.drain.fire()
	assertDeadlineError(t, <-result)
	e := h.td.logs.waitForMessage(t, msgTaskCommit)

	commit := spanNamed(t, rec, tracing.SpanTaskCommit, 1)
	assertUnderRoot(t, commit)
	if outcomeOf(commit) != string(commitFailed) || commit.Status().Code != codes.Unset {
		t.Errorf("commit span outcome %q status %+v", outcomeOf(commit), commit.Status())
	}
	if n := h.td.logs.countMessage(msgCommitFailed); n != 0 {
		t.Errorf("%d %q warnings on the drain's own cancellation, want 0", n, msgCommitFailed)
	}
	if e.attrs["outcome"] != any(string(commitFailed)) {
		t.Errorf("commit entry outcome %v", e.attrs["outcome"])
	}
	assertEntrySpan(t, e, commit.SpanContext().SpanID())
}

// runAbandonedAttempt runs one attempt whose webhook blocks until renewal 1 answers with renewal,
// so the execution is cancelled and the commit skipped.
func runAbandonedAttempt(t *testing.T, h *executionHarness, renewal renewalResponse) {
	t.Helper()
	answerRenewal(h.heartbeatConn, 1, renewal)
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	h.transport.waitForRequests(t, 1)
	h.tickers.waitCreated(t, 1)
	h.tickers.fire()
	<-attemptReturned
	stopAndRequireNil(t, cancel, result)
}

// blockUntilCancelled answers every try by blocking until the request context ends.
func blockUntilCancelled(_ int, r *http.Request) scriptedAnswer {
	<-r.Context().Done()
	return scriptedAnswer{block: true}
}

// Cases 4 (cancelled), 6-7 and 14: an attempt abandoned by Lease loss or a failed renewal logs the
// cancelled execution on the execution span, the warning on the renewal span, and the skipped
// commit on the Workflow root (the FR-007 exception: no commit span exists).
func TestLogCorrelation_AbandonedAttempt(t *testing.T) {
	cases := []struct {
		name    string
		renewal renewalResponse
		warning string
		outcome renewalOutcome
	}{
		{"lease lost", renewalResponse{rowsAffected: 0}, msgLeaseLost, renewalLeaseLost},
		{"heartbeat failed", renewalResponse{err: errRenewalBroke}, msgHeartbeatFailed, renewalFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, rec := newExecTracingHarness(t, wiringWebhookPayload, blockUntilCancelled)
			useCorrelatingLogger(h.td)
			runAbandonedAttempt(t, h, tc.renewal)

			exec := spanNamed(t, rec, tracing.SpanWebhookExecution, 1)
			if outcomeOf(exec) != string(executionCancelled) {
				t.Fatalf("execution outcome %q, want cancelled", outcomeOf(exec))
			}
			e := awaitExecutionEntry(t, h.td.logs)
			if e.msg != msgTaskExecuted || e.attrs["outcome"] != any(string(executionCancelled)) {
				t.Errorf("execution entry %q %v", e.msg, e.attrs)
			}
			assertEntrySpan(t, e, exec.SpanContext().SpanID())

			renewal := oneSpanNamed(t, rec, tracing.SpanLeaseRenewal)
			assertRenewalSpan(t, h.td.d, renewal, tc.outcome)
			assertEntrySpan(t, onlyEntry(t, h.td.logs, tc.warning), renewal.SpanContext().SpanID())

			skipped := onlyEntry(t, h.td.logs, msgTaskCommit)
			if skipped.attrs["outcome"] != any(string(commitSkipped)) {
				t.Fatalf("commit entry outcome %v, want skipped", skipped.attrs["outcome"])
			}
			assertEntrySpan(t, skipped, rootSpanID())
			if len(spansNamed(rec, tracing.SpanTaskCommit)) != 0 {
				t.Error("a skipped commit recorded a commit span")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Export off (case 16, US-1 AS-4).
// ---------------------------------------------------------------------------

// startExportOffTracer returns the tracer of a provider started with export off, as run builds it
// when OTEL_EXPORTER_OTLP_ENDPOINT is empty.
func startExportOffTracer(t *testing.T) trace.Tracer {
	t.Helper()
	p, err := tracing.Start(t.Context(), tracing.Settings{Endpoint: "", ServiceName: "svc", Role: "worker"})
	if err != nil {
		t.Fatalf("tracing.Start: %v", err)
	}
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { p.Shutdown(context.WithoutCancel(t.Context())) }) })
	return p.Tracer()
}

func TestLogCorrelation_ExportOff(t *testing.T) {
	tracer := startExportOffTracer(t)
	root := rootSpanID().String()

	h, _ := newCommitTracingHarness(t, alwaysReply(reply(http.StatusOK, "ok")), 1)
	h.td.d.tracer = tracer
	useCorrelatingLogger(h.td)
	h.runOnce(t)

	seen := map[string]string{}
	for _, msg := range []string{msgClaimAttempt, msgTaskExecuted, msgTaskCommit} {
		e := onlyEntry(t, h.td.logs, msg)
		tid, _ := entryTraceID(e)
		sid, _ := entrySpanID(e)
		if tid != traceWorkflowRoot().TraceID().String() {
			t.Errorf("%q trace_id = %q, want %s", msg, tid, traceWorkflowRoot().TraceID().String())
		}
		if !spanIDHex.MatchString(sid) || sid == "0000000000000000" || sid == root {
			t.Errorf("%q span_id = %q, want a valid operation span ID other than the root", msg, sid)
		}
		if other, dup := seen[sid]; dup {
			t.Errorf("%q and %q share span_id %s", other, msg, sid)
		}
		seen[sid] = msg
	}
	if e := onlyEntry(t, h.td.logs, msgTaskCommit); e.attrs["outcome"] != any(string(commitCommitted)) {
		t.Errorf("commit outcome %v, want committed", e.attrs["outcome"])
	}

	skipped, _ := newExecTracingHarness(t, wiringWebhookPayload, blockUntilCancelled)
	skipped.td.d.tracer = tracer
	useCorrelatingLogger(skipped.td)
	runAbandonedAttempt(t, skipped, renewalResponse{rowsAffected: 0})
	e := onlyEntry(t, skipped.td.logs, msgTaskCommit)
	if e.attrs["outcome"] != any(string(commitSkipped)) {
		t.Fatalf("commit outcome %v, want skipped", e.attrs["outcome"])
	}
	assertEntrySpan(t, e, rootSpanID())
}
