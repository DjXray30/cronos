//go:build integration

package worker

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"cronos/internal/uuid"
)

// ---------------------------------------------------------------------------
// Execution integration harness (017 research R-11). TC-107 (TC-I-006 → TC-32): the production
// sender against a local receiver. TC-108: the running Worker executes a sweep-claimed Task.
// ---------------------------------------------------------------------------

// receivedRequest is one request a receiver got.
type receivedRequest struct {
	method, path string
	header       http.Header
	body         []byte
}

// recordingReceiver is an httptest handler that records every request and answers from answer,
// called with the 1-based request number. answer may block on the request's context.
type recordingReceiver struct {
	answer  func(n int, r *http.Request) (status int, body string)
	changed *broadcast

	mu   sync.Mutex
	reqs []receivedRequest
}

func newRecordingReceiver(answer func(n int, r *http.Request) (int, string)) *recordingReceiver {
	return &recordingReceiver{answer: answer, changed: newBroadcast()}
}

func (rr *recordingReceiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	rr.mu.Lock()
	rr.reqs = append(rr.reqs, receivedRequest{method: r.Method, path: r.URL.Path, header: r.Header.Clone(), body: body})
	n := len(rr.reqs)
	rr.mu.Unlock()
	rr.changed.notify()
	status, answer := rr.answer(n, r)
	w.WriteHeader(status)
	_, _ = io.WriteString(w, answer)
}

func (rr *recordingReceiver) requests() []receivedRequest {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	return append([]receivedRequest(nil), rr.reqs...)
}

// waitForRequests waits, bounded, until n requests have arrived.
func (rr *recordingReceiver) waitForRequests(t *testing.T, n int) {
	t.Helper()
	waitWithin(t, rr.changed, readinessBound, fmt.Sprintf("%d receiver requests", n),
		func() bool { return len(rr.requests()) >= n })
}

// statusSequence answers request n with statuses[n-1] (the last one after that) and body
// "answer <n>".
func statusSequence(statuses ...int) func(int, *http.Request) (int, string) {
	return func(n int, _ *http.Request) (int, string) {
		return statuses[min(n, len(statuses))-1], fmt.Sprintf("answer %d", n)
	}
}

// startReceiver serves rr on 127.0.0.1 until the test ends.
func startReceiver(t *testing.T, rr *recordingReceiver) string {
	t.Helper()
	srv := httptest.NewServer(rr)
	t.Cleanup(srv.Close)
	return srv.URL
}

// assertIdenticalTries requires every request to equal the first in method, path, headers and body.
func assertIdenticalTries(t *testing.T, reqs []receivedRequest) {
	t.Helper()
	for i, r := range reqs[1:] {
		if r.method != reqs[0].method || r.path != reqs[0].path || !reflect.DeepEqual(r.header, reqs[0].header) || !bytes.Equal(r.body, reqs[0].body) {
			t.Errorf("request %d = %s %s %v %q, want identical to request 1 = %s %s %v %q",
				i+2, r.method, r.path, r.header, r.body, reqs[0].method, reqs[0].path, reqs[0].header, reqs[0].body)
		}
	}
}

// ---------------------------------------------------------------------------
// TC-107
// ---------------------------------------------------------------------------

func TestExecutionIntegration_TCI006_TC32(t *testing.T) {
	const body = `{"order":7,"lines":["a","b"]}`
	cases := []struct {
		name     string
		statuses []int
		outcome  executionOutcome
		tries    int
		status   int
	}{
		{"503_503_200", []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusOK}, executionSucceeded, 3, http.StatusOK},
		{"first_try_2xx", []int{http.StatusCreated}, executionSucceeded, 1, http.StatusCreated},
		{"4xx", []int{http.StatusNotFound}, executionPermanentFailure, 1, http.StatusNotFound},
		{"5xx_every_try", []int{http.StatusInternalServerError}, executionTransientFailure, 4, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rr := newRecordingReceiver(statusSequence(tc.statuses...))
			srvURL := startReceiver(t, rr)
			sender := newWebhookSender()
			timers := &immediateTimers{}
			sender.newRetryTimer = timers.factory
			task := claimedTask{
				id: uuid.NewV4(), attemptCount: 2, workflowID: uuid.NewV4(), leaseToken: uuid.NewV4(),
				payload: []byte(`{"url":"` + srvURL + `/hooks/orders","method":"PUT",` +
					`"headers":{"X-Trace":"abc","X-Tenant":"t1"},"body":` + body + `}`),
			}

			got := sender.execute(t.Context(), task, identityRedact)

			assertOutcome(t, got, tc.outcome, tc.tries, tc.status)
			if want := fmt.Sprintf("answer %d", tc.tries); string(got.body) != want {
				t.Errorf("body %q, want the last answer %q", got.body, want)
			}
			reqs := rr.requests()
			if len(reqs) != tc.tries {
				t.Fatalf("receiver got %d requests, want %d", len(reqs), tc.tries)
			}
			assertIdenticalTries(t, reqs)
			first := reqs[0]
			if first.method != http.MethodPut || first.path != "/hooks/orders" || string(first.body) != body {
				t.Errorf("request %s %s %q, want PUT /hooks/orders %q", first.method, first.path, first.body, body)
			}
			assertHeaderValues(t, first.header, "Idempotency-Key", task.id+"_2")
			assertHeaderValues(t, first.header, "X-Trace", "abc")
			assertHeaderValues(t, first.header, "X-Tenant", "t1")
			assertHeaderValues(t, first.header, "Content-Type", "application/json")
			if v := first.header.Values("Accept-Encoding"); len(v) != 0 {
				t.Errorf("Accept-Encoding %q, want none", v)
			}
			waits := timers.durations()
			if len(waits) != tc.tries-1 {
				t.Errorf("%d waits, want %d", len(waits), tc.tries-1)
			}
			for i, d := range waits {
				nominal := nominalWebhookRetryDelay(i + 1)
				if d < nominal/2 || d > nominal {
					t.Errorf("wait %d = %s, want within [%s, %s]", i+1, d, nominal/2, nominal)
				}
			}
		})
	}
	t.Run("3xx_unparseable_location", func(t *testing.T) {
		rr := newRecordingReceiver(func(int, *http.Request) (int, string) { return http.StatusFound, "found" })
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "http://[::1")
			rr.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		got := newWebhookSender().execute(t.Context(), taskWithPayload(`{"url":"`+srv.URL+`/x"}`), identityRedact)
		assertOutcome(t, got, executionPermanentFailure, 1, http.StatusFound)
		if got.reason == nil || got.reason.Error() != "worker: execution: webhook answered: HTTP 302" {
			t.Errorf("reason = %v, want the HTTP 302 reason", got.reason)
		}
		if n := len(rr.requests()); n != 1 {
			t.Errorf("receiver got %d requests, want 1", n)
		}
	})
}

// ---------------------------------------------------------------------------
// TC-108
// ---------------------------------------------------------------------------

// executionDaemonIntegration is the S-15 Daemon harness with the listener off, a hand-fired
// heartbeat ticker and immediate retry waits, plus one seeded Eligible Task that targets rr.
type executionDaemonIntegration struct {
	*claimDaemonIntegration
	tickers *fakeRetryTimers
	rr      *recordingReceiver
	id, wf  string
}

const executionIntegrationBody = `{"order": 7}`

func newExecutionDaemonIntegration(t *testing.T, rr *recordingReceiver) *executionDaemonIntegration {
	t.Helper()
	f := &executionDaemonIntegration{claimDaemonIntegration: newClaimDaemonIntegration(t), tickers: newFakeRetryTimers(), rr: rr}
	f.d.wake = make(chan struct{}) // S-13 off switch: the sweep is the only trigger.
	f.d.newHeartbeatTicker = f.tickers.factory
	timers := &immediateTimers{}
	f.d.webhooks.newRetryTimer = timers.factory
	srvURL := startReceiver(t, rr)
	ctx := t.Context()
	f.wf = seedWorkflow(ctx, t, f.sqlDB)
	payload := `{"url":"` + srvURL + `/hook","method":"PATCH","headers":{"X-Trace":"abc","X-Tenant":"t1"},"body":` + executionIntegrationBody + `}`
	f.id = seedTask(ctx, t, f.sqlDB, f.wf, taskSeed{state: "Eligible", payload: payload, attemptCount: 2, createdAgo: time.Minute})
	return f
}

// awaitExecutionEntry waits, bounded, for the execution entry and returns it.
func (f *executionDaemonIntegration) awaitExecutionEntry(t *testing.T) recordedEntry {
	t.Helper()
	waitWithin(t, f.logs.changed, readinessBound, "execution entry", func() bool {
		return len(executionEntries(f.logs)) > 0
	})
	return executionEntries(f.logs)[0]
}

func TestExecutionIntegration_DaemonExecutesSweepClaimedTask(t *testing.T) {
	f := newExecutionDaemonIntegration(t, newRecordingReceiver(statusSequence(http.StatusOK)))
	stop := f.start(t)
	f.ticker.fire()
	entry := f.awaitExecutionEntry(t)
	stop()

	reqs := f.rr.requests()
	if len(reqs) != 1 {
		t.Fatalf("receiver got %d requests, want 1", len(reqs))
	}
	r := reqs[0]
	if r.method != http.MethodPatch || r.path != "/hook" || !jsonEqual(t, r.body, []byte(executionIntegrationBody)) {
		t.Errorf("request %s %s %q, want PATCH /hook with the body", r.method, r.path, r.body)
	}
	assertHeaderValues(t, r.header, "Idempotency-Key", f.id+"_3")
	assertHeaderValues(t, r.header, "X-Trace", "abc")
	assertHeaderValues(t, r.header, "X-Tenant", "t1")
	if n := len(executionEntries(f.logs)); n != 1 {
		t.Errorf("%d execution entries, want 1", n)
	}
	if entry.attrs["task_id"] != any(f.id) || entry.attrs["workflow_id"] != any(f.wf) || entry.attrs["attempt_count"] != any(int64(3)) ||
		entry.attrs["outcome"] != any(string(executionSucceeded)) {
		t.Errorf("execution entry %v, want task_id %s, workflow_id %s, attempt_count 3, outcome success", entry.attrs, f.id, f.wf)
	}
	f.requireCommittedSuccess(t, "answer 1")
}

func TestExecutionIntegration_HeldExecutionRenewsLease(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	releaseReceiver := func() { once.Do(func() { close(release) }) }
	f := newExecutionDaemonIntegration(t, newRecordingReceiver(func(_ int, r *http.Request) (int, string) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
		return http.StatusOK, "done"
	}))
	stop := f.start(t)
	// Registered after start's own cleanup, so it runs first: a failure releases the receiver
	// before stop waits for the attempt.
	t.Cleanup(releaseReceiver)
	f.ticker.fire()
	f.rr.waitForRequests(t, 1)
	waitWithin(t, f.tickers.created.changed, readinessBound, "heartbeat ticker created",
		func() bool { return f.tickers.created.Load() >= 1 })

	ctx := t.Context()
	setLease(ctx, t, f.sqlDB, f.id, "expires_at = NOW() + $2::interval", "2 seconds")
	f.tickers.fire()
	pollUntil(t, "Lease renewed during the execution", func(ctx context.Context) bool {
		var ahead bool
		err := f.sqlDB.QueryRowContext(ctx,
			"SELECT expires_at > NOW() + interval '20 seconds' FROM tasks WHERE id = $1", f.id).Scan(&ahead)
		return err == nil && ahead
	})
	releaseReceiver()
	entry := f.awaitExecutionEntry(t)
	stop()
	if entry.attrs["outcome"] != any(string(executionSucceeded)) || entry.attrs["tries"] != any(int64(1)) {
		t.Errorf("execution entry %v, want success after 1 try", entry.attrs)
	}
	f.requireCommittedSuccess(t, "done")
}

func TestExecutionIntegration_RetriesLeaveRowUnchanged(t *testing.T) {
	proceed := make(chan struct{})
	var once sync.Once
	letProceed := func() { once.Do(func() { close(proceed) }) }
	answers := statusSequence(http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusOK)
	f := newExecutionDaemonIntegration(t, newRecordingReceiver(func(n int, r *http.Request) (int, string) {
		if n == 1 {
			select {
			case <-proceed:
			case <-r.Context().Done():
			}
		}
		return answers(n, r)
	}))
	stop := f.start(t)
	t.Cleanup(letProceed)
	f.ticker.fire()
	f.rr.waitForRequests(t, 1)
	ctx := t.Context()
	claimed := readTask(ctx, t, f.sqlDB, f.id)
	letProceed()
	entry := f.awaitExecutionEntry(t)
	stop()

	if entry.attrs["outcome"] != any(string(executionSucceeded)) || entry.attrs["tries"] != any(int64(3)) {
		t.Errorf("execution entry %v, want success after 3 tries", entry.attrs)
	}
	if claimed.state != "Claimed" {
		t.Errorf("row %+v at claim time, want Claimed", claimed)
	}
	f.requireCommittedSuccess(t, "answer 3")
	if after := readTask(ctx, t, f.sqlDB, f.id); after.attemptCount != claimed.attemptCount || after.nextEligibleAt != claimed.nextEligibleAt ||
		after.workerID != claimed.workerID {
		t.Errorf("commit changed attempt_count, next_eligible_at or worker_id:\n claimed %+v\n after   %+v", claimed, after)
	}
}
