package worker

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"cronos/internal/task"
)

// ---------------------------------------------------------------------------
// TC-106: the Daemon executes every claimed Task under its heartbeat and logs one entry.
// ---------------------------------------------------------------------------

const (
	msgTaskExecuted        = "worker task executed"
	msgTaskExecutionFailed = "worker task execution failed"
	wiringWebhookPayload   = `{"url":"http://receiver.test/hook","headers":{"X-Trace":"t"},"body":{"a":1}}`
)

// executionHarness is the S-16 wiringHarness with the production execution step, on a test
// webhook sender whose transport is scripted.
type executionHarness struct {
	*wiringHarness
	transport *scriptedTransport
	tryBounds *fakeRenewalBounds
}

// newExecutionHarness claims one Task with payload (and leaseToken) and answers its tries with
// respond.
func newExecutionHarness(t *testing.T, payload, leaseToken string, respond func(int, *http.Request) scriptedAnswer) *executionHarness {
	t.Helper()
	h := newWiringHarness(t)
	transport := newScriptedTransport(respond)
	sender, _, tryBounds := newTestWebhookSender(t, transport)
	h.td.d.webhooks = sender
	h.td.d.handleClaimedTask = h.td.d.executeClaimedTask
	h.mainConn.respond = func(int) claimResponse {
		return claimResponse{row: []driver.Value{"task-1", []byte(payload), leaseToken, int64(1), "workflow-1"}}
	}
	return &executionHarness{wiringHarness: h, transport: transport, tryBounds: tryBounds}
}

// useWaitTimers replaces the retry-wait timer with one fired by hand.
func (h *executionHarness) useWaitTimers() *fakeRetryTimers {
	timers := newFakeRetryTimers()
	h.td.d.webhooks.newRetryTimer = timers.factory
	return timers
}

// executionEntries returns the execution entries recorded so far.
func executionEntries(logs *logStore) []recordedEntry {
	return filterExecutionEntries(logs.snapshot())
}

// filterExecutionEntries keeps the execution entries of entries. It takes no lock, so a
// logStore.waitUntil predicate, which runs under the store's lock, can use it.
func filterExecutionEntries(entries []recordedEntry) []recordedEntry {
	var out []recordedEntry
	for _, e := range entries {
		if e.msg == msgTaskExecuted || e.msg == msgTaskExecutionFailed {
			out = append(out, e)
		}
	}
	return out
}

// awaitExecutionEntry blocks until one execution entry is recorded and returns it.
func awaitExecutionEntry(t *testing.T, logs *logStore) recordedEntry {
	t.Helper()
	logs.waitUntil(t, func(entries []recordedEntry) bool { return len(filterExecutionEntries(entries)) > 0 })
	return executionEntries(logs)[0]
}

// assertExecutionEntry requires exactly one execution entry, at level with msg, whose attributes
// are exactly want plus an "error" attribute when wantError is set (checked by containment).
func assertExecutionEntry(t *testing.T, logs *logStore, level slog.Level, msg string, want map[string]any, wantError string) {
	t.Helper()
	entries := executionEntries(logs)
	if len(entries) != 1 {
		t.Fatalf("execution entries = %+v, want exactly one", entries)
	}
	e := entries[0]
	attrs := maps.Clone(e.attrs)
	errText, hasError := attrs["error"].(string)
	delete(attrs, "error")
	if e.level != level || e.msg != msg || fmt.Sprint(attrs) != fmt.Sprint(want) {
		t.Errorf("entry = %s %q %v, want %s %q %v", e.level, e.msg, attrs, level, msg, want)
	}
	for k, v := range want {
		if _, isInt := v.(int64); isInt != isInt64(attrs[k]) {
			t.Errorf("attribute %s = %T, want %T", k, attrs[k], v)
		}
	}
	switch {
	case wantError == "" && hasError:
		t.Errorf("entry has error %q, want none", errText)
	case wantError != "" && !strings.Contains(errText, wantError):
		t.Errorf("entry error %q, want it to contain %q", errText, wantError)
	}
}

// assertNoOpExecutionEntry requires e to be the DEBUG entry of an empty-object execution: Success
// with 0 tries and no status or error, for taskID on workflowID at attempt 1 (TC-91).
func assertNoOpExecutionEntry(t *testing.T, e recordedEntry, taskID, workflowID string) {
	t.Helper()
	want := map[string]any{
		"task_id": taskID, "workflow_id": workflowID, "attempt_count": int64(1), "outcome": "success", "tries": int64(0),
	}
	if e.level != slog.LevelDebug || e.msg != msgTaskExecuted || fmt.Sprint(e.attrs) != fmt.Sprint(want) {
		t.Errorf("entry = %s %q %v, want DEBUG %q %v", e.level, e.msg, e.attrs, msgTaskExecuted, want)
	}
}

func isInt64(v any) bool {
	_, ok := v.(int64)
	return ok
}

// executionAttrs is the attribute set of an execution entry for task-1 on workflow-1.
func executionAttrs(outcome executionOutcome, tries, statusCode int) map[string]any {
	attrs := map[string]any{
		"task_id": "task-1", "workflow_id": "workflow-1", "attempt_count": int64(1),
		"outcome": string(outcome), "tries": int64(tries),
	}
	if statusCode != 0 {
		attrs["status_code"] = int64(statusCode)
	}
	return attrs
}

func TestExecutionWiring_ProductionStepExecutesClaimedTask(t *testing.T) {
	h := newExecutionHarness(t, wiringWebhookPayload, "lease-token-1", alwaysReply(reply(http.StatusOK, "ok")))
	attemptReturned := h.wrapAttempt()
	cancel, result := h.start(t)
	<-attemptReturned

	reqs := h.transport.requests()
	if len(reqs) != 1 {
		t.Fatalf("transport received %d requests, want 1", len(reqs))
	}
	assertHeaderValues(t, reqs[0].header, "Idempotency-Key", "task-1_1")
	if reqs[0].errAtSend != nil {
		t.Errorf("try sent under an ended context: %v", reqs[0].errAtSend)
	}
	entries := h.td.logs.snapshot()
	claimAt := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgClaimAttempt })
	execAt := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgTaskExecuted })
	commitAt := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgTaskCommit })
	if claimAt < 0 || execAt <= claimAt || commitAt <= execAt {
		t.Errorf("entries %+v, want the claim entry, then the execution entry, then the commit entry", entries)
	}
	assertExecutionEntry(t, h.td.logs, slog.LevelDebug, msgTaskExecuted, executionAttrs(executionSucceeded, 1, http.StatusOK), "")
	if n := len(h.mainConn.recorded()); n != 1 {
		t.Errorf("Main pool received %d statements, want only the claim", n)
	}
	stopAndRequireNil(t, cancel, result)
	h.assertPoolDisciplineWithCommit(t, successTransactionStatements...)
}

func TestExecutionWiring_LogEntryPerOutcome(t *testing.T) {
	cases := []struct {
		name      string
		payload   string
		answer    scriptedAnswer
		level     slog.Level
		msg       string
		attrs     map[string]any
		wantError string
		state     task.State
	}{
		{
			"success", wiringWebhookPayload, reply(http.StatusOK, "ok"), slog.LevelDebug, msgTaskExecuted,
			executionAttrs(executionSucceeded, 1, http.StatusOK), "", task.StateSucceeded,
		},
		{
			"permanent failure", wiringWebhookPayload, reply(http.StatusNotFound, "no"), slog.LevelWarn, msgTaskExecutionFailed,
			executionAttrs(executionPermanentFailure, 1, http.StatusNotFound), "worker: execution: webhook answered: HTTP 404",
			task.StateEligible,
		},
		{
			"transient failure", wiringWebhookPayload, reply(http.StatusInternalServerError, "down"), slog.LevelWarn, msgTaskExecutionFailed,
			executionAttrs(executionTransientFailure, 4, http.StatusInternalServerError), "worker: execution: webhook answered: HTTP 500",
			task.StateEligible,
		},
		{
			"empty object", `{}`, reply(http.StatusOK, ""), slog.LevelDebug, msgTaskExecuted,
			executionAttrs(executionSucceeded, 0, 0), "", task.StateSucceeded,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newExecutionHarness(t, tc.payload, "lease-token-1", alwaysReply(tc.answer))
			attemptReturned := h.wrapAttempt()
			cancel, result := h.start(t)
			<-attemptReturned
			stopAndRequireNil(t, cancel, result)
			assertExecutionEntry(t, h.td.logs, tc.level, tc.msg, tc.attrs, tc.wantError)
			assertSingleCommitEntry(t, h.td.logs, commitCommitted, tc.state)
		})
	}
	t.Run("cancelled after a received 503", func(t *testing.T) {
		h := newExecutionHarness(t, wiringWebhookPayload, "lease-token-1", alwaysReply(reply(http.StatusServiceUnavailable, "busy")))
		waits := h.useWaitTimers()
		answerRenewal(h.heartbeatConn, 1, renewalResponse{rowsAffected: 0})
		cancel, result := h.start(t)
		waits.waitCreated(t, 1)
		h.tickers.waitCreated(t, 1)
		h.tickers.fire()
		awaitExecutionEntry(t, h.td.logs)
		stopAndRequireNil(t, cancel, result)
		assertExecutionEntry(t, h.td.logs, slog.LevelDebug, msgTaskExecuted,
			executionAttrs(executionCancelled, 1, http.StatusServiceUnavailable), "worker: lease lost")
		assertSingleCommitEntry(t, h.td.logs, commitSkipped, "")
	})
}

func TestExecutionWiring_LogsNeverRevealSecrets(t *testing.T) {
	const (
		secretDSN      = "postgres://u:s3cr%40pw@db.invalid/cronos"
		rawPassword    = "s3cr@pw"
		escapedPasswd  = "s3cr%40pw"
		urlUser        = "hookUserSentinel"
		urlPass        = "hookPassSentinel"
		urlToken       = "hookTokenSentinel"
		headerName     = "X-Header-Name-Sentinel"
		headerValue    = "header-value-sentinel"
		requestBody    = "request-body-sentinel"
		responseBody   = "response-body-sentinel"
		leaseTokenMark = "lease-token-sentinel-4e8"
	)
	hookURL := "http://" + urlUser + ":" + urlPass + "@127.0.0.1:9/hook?token=" + urlToken
	payload := `{"url":"` + hookURL + `","headers":{"` + headerName + `":"` + headerValue + `"},"body":{"note":"` + requestBody + `"}}`
	forms := []string{
		secretDSN, rawPassword, escapedPasswd, urlUser, urlPass, urlToken, headerName, headerValue,
		requestBody, responseBody, leaseTokenMark,
	}
	assertNoSecret := func(t *testing.T, logs *logStore) {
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
	urlErr := &url.Error{Op: "Post", URL: hookURL, Err: networkFailure().err}

	for _, tc := range []struct {
		name   string
		answer scriptedAnswer
	}{
		{"network failure quoting the URL", scriptedAnswer{err: urlErr}},
		{"5xx with a secret body", reply(http.StatusBadGateway, responseBody)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newExecutionHarness(t, payload, leaseTokenMark, alwaysReply(tc.answer))
			h.td.d.cfg.DatabaseURL = secretDSN
			attemptReturned := h.wrapAttempt()
			cancel, result := h.start(t)
			<-attemptReturned
			stopAndRequireNil(t, cancel, result)
			if n := len(executionEntries(h.td.logs)); n != 1 {
				t.Fatalf("%d execution entries, want 1", n)
			}
			assertNoSecret(t, h.td.logs)
		})
	}
	t.Run("heartbeat failure quoting DATABASE_URL", func(t *testing.T) {
		h := newExecutionHarness(t, payload, leaseTokenMark, alwaysReply(scriptedAnswer{block: true}))
		h.td.d.cfg.DatabaseURL = secretDSN
		answerRenewal(h.heartbeatConn, 1, renewalResponse{
			err: fmt.Errorf("%w: dial %s (password %s, escaped %s)", errFakeRenewal, secretDSN, rawPassword, escapedPasswd),
		})
		cancel, result := h.start(t)
		h.transport.waitForRequests(t, 1)
		h.tickers.waitCreated(t, 1)
		h.tickers.fire()
		entry := awaitExecutionEntry(t, h.td.logs)
		stopAndRequireNil(t, cancel, result)
		if entry.attrs["outcome"] != any(string(executionCancelled)) {
			t.Errorf("outcome %v, want cancelled", entry.attrs["outcome"])
		}
		if s, _ := entry.attrs["error"].(string); !strings.Contains(s, "[REDACTED]") || !strings.Contains(s, "worker: heartbeat failed") {
			t.Errorf("execution error %q, want the heartbeat failure with [REDACTED]", s)
		}
		assertNoSecret(t, h.td.logs)
	})
}

func TestExecutionWiring_LeaseLostAbortsExecution(t *testing.T) {
	h := newExecutionHarness(t, wiringWebhookPayload, "lease-token-1", alwaysReply(scriptedAnswer{block: true}))
	answerRenewal(h.heartbeatConn, 1, renewalResponse{rowsAffected: 0})
	cancel, result := h.start(t)
	h.transport.waitForRequests(t, 1)
	h.tickers.waitCreated(t, 1)
	h.tickers.fire()
	awaitExecutionEntry(t, h.td.logs)
	stopAndRequireNil(t, cancel, result)

	req := h.transport.requests()[0]
	select {
	case <-req.ctxDone:
	default:
		t.Error("the try's context did not end")
	}
	assertExecutionEntry(t, h.td.logs, slog.LevelDebug, msgTaskExecuted, executionAttrs(executionCancelled, 1, 0), "worker: lease lost")
	assertSingleCommitEntry(t, h.td.logs, commitSkipped, "")
	h.assertPoolDiscipline(t)
	lost := h.td.logs.waitForMessage(t, msgLeaseLost)
	if want := map[string]any{"task_id": "task-1", "workflow_id": "workflow-1"}; fmt.Sprint(lost.attrs) != fmt.Sprint(want) {
		t.Errorf("lease-lost warning attributes %v, want %v", lost.attrs, want)
	}
	assertRequestCount(t, h.transport, 1)
}

func TestExecutionWiring_DrainContinuesExecution(t *testing.T) {
	// assertOnlyCanceled requires the Cancelled entry's error to be the plain drain cancellation.
	assertOnlyCanceled := func(t *testing.T, logs *logStore, tries, statusCode int) {
		t.Helper()
		assertExecutionEntry(t, logs, slog.LevelDebug, msgTaskExecuted, executionAttrs(executionCancelled, tries, statusCode),
			"worker: execution cancelled: context canceled")
	}
	assertNoGoroutines := func(t *testing.T, d *Daemon) {
		t.Helper()
		if n := d.liveGoroutines.Load(); n != 0 {
			t.Errorf("liveGoroutines = %d after Run returned, want 0", n)
		}
	}

	t.Run("during try", func(t *testing.T) {
		h := newExecutionHarness(t, wiringWebhookPayload, "lease-token-1", alwaysReply(scriptedAnswer{block: true}))
		cancel, result := h.start(t)
		h.transport.waitForRequests(t, 1)
		cancel()
		<-h.td.drain.created
		h.tick(t, 1)
		h.tick(t, 2)
		req := h.transport.requests()[0]
		if err := req.ctxErr(); err != nil {
			t.Errorf("try context ended on SIGTERM: %v", err)
		}
		if n := len(executionEntries(h.td.logs)); n != 0 {
			t.Errorf("%d execution entries before the drain bound, want 0", n)
		}
		h.td.drain.fire()
		assertDeadlineError(t, <-result)
		assertOnlyCanceled(t, h.td.logs, 1, 0)
		assertNoGoroutines(t, h.td.d)
	})
	t.Run("during wait", func(t *testing.T) {
		h := newExecutionHarness(t, wiringWebhookPayload, "lease-token-1", replySequence(
			reply(http.StatusServiceUnavailable, "busy"), reply(http.StatusOK, "ok")))
		waits := h.useWaitTimers()
		cancel, result := h.start(t)
		waits.waitCreated(t, 1)
		cancel()
		<-h.td.drain.created
		h.tick(t, 1)
		if n := len(executionEntries(h.td.logs)); n != 0 {
			t.Errorf("%d execution entries during the wait, want 0", n)
		}
		if waits.allStopped() {
			t.Error("the wait timer was stopped by SIGTERM")
		}
		waits.fire()
		if err := <-result; err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
		assertExecutionEntry(t, h.td.logs, slog.LevelDebug, msgTaskExecuted, executionAttrs(executionSucceeded, 2, http.StatusOK), "")
		assertNoGoroutines(t, h.td.d)
	})
	t.Run("drain bound during wait", func(t *testing.T) {
		h := newExecutionHarness(t, wiringWebhookPayload, "lease-token-1", replySequence(
			reply(http.StatusServiceUnavailable, "busy"), reply(http.StatusOK, "ok")))
		waits := h.useWaitTimers()
		cancel, result := h.start(t)
		waits.waitCreated(t, 1)
		cancel()
		<-h.td.drain.created
		h.td.drain.fire()
		err := <-result
		assertDeadlineError(t, err)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Run() = %v, want the drain deadline", err)
		}
		assertOnlyCanceled(t, h.td.logs, 1, http.StatusServiceUnavailable)
		assertRequestCount(t, h.transport, 1)
		assertNoGoroutines(t, h.td.d)
	})
}
