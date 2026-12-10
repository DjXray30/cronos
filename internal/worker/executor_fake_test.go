package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Webhook execution test harness (017 research R-10): a scripted http.RoundTripper installed as the
// sender's transport, immediate retry timers, a pinned jitter source and fakeRenewalBounds as the
// per-try timeout. No wall clock and no real network.
// ---------------------------------------------------------------------------

var errScriptedBodyRead = errors.New("scripted transport: body read failed")

// recordedRequest is one request the scripted transport received. The request context is kept only
// through its accessors (containedctx); errAtSend is its Err when RoundTrip was called.
// contentLength is the request's ContentLength, which the transport writes as Content-Length.
type recordedRequest struct {
	method        string
	url           string
	header        http.Header
	body          []byte
	ctxErr        func() error
	ctxDone       <-chan struct{}
	errAtSend     error
	contentLength int64
}

// scriptedAnswer is the transport's answer to one try. err fails the try with no response; block
// waits for the request context to end and returns its error. Otherwise the answer has status,
// header and body. bodyErrAfter > 0 fails the body read after that many bytes; bodyBlock blocks the
// body read until the request context ends, then returns its error.
type scriptedAnswer struct {
	status       int
	body         []byte
	header       http.Header
	err          error
	block        bool
	bodyErrAfter int
	bodyBlock    bool
}

// reply is a complete answer with status and body.
func reply(status int, body string) scriptedAnswer {
	return scriptedAnswer{status: status, body: []byte(body)}
}

// networkFailure is a connection-refused dial error, as net/http's transport returns it.
func networkFailure() scriptedAnswer {
	return scriptedAnswer{err: &net.OpError{
		Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED),
	}}
}

// scriptedTransport implements http.RoundTripper with a per-try answer function. It records every
// request and counts the response bodies it opened and the ones closed.
type scriptedTransport struct {
	// respond answers try n (1-based). Set it before the first request.
	respond func(try int, req *http.Request) scriptedAnswer
	changed *broadcast

	mu     sync.Mutex
	reqs   []recordedRequest
	opened int
	closed int
}

func newScriptedTransport(respond func(try int, req *http.Request) scriptedAnswer) *scriptedTransport {
	return &scriptedTransport{respond: respond, changed: newBroadcast()}
}

// alwaysReply answers every try the same.
func alwaysReply(a scriptedAnswer) func(int, *http.Request) scriptedAnswer {
	return func(int, *http.Request) scriptedAnswer { return a }
}

// replySequence answers try n with answers[n-1], and the last answer after that.
func replySequence(answers ...scriptedAnswer) func(int, *http.Request) scriptedAnswer {
	return func(try int, _ *http.Request) scriptedAnswer {
		return answers[min(try, len(answers))-1]
	}
}

func (s *scriptedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		body, _ = io.ReadAll(req.Body)
		_ = req.Body.Close()
	}
	ctx := req.Context()
	rec := recordedRequest{
		method: req.Method, url: req.URL.String(), header: req.Header.Clone(), body: body,
		ctxErr: ctx.Err, ctxDone: ctx.Done(), errAtSend: ctx.Err(),
		contentLength: req.ContentLength,
	}
	s.mu.Lock()
	s.reqs = append(s.reqs, rec)
	try := len(s.reqs)
	s.mu.Unlock()
	s.changed.notify()

	answer := s.respond(try, req)
	switch {
	case answer.block:
		<-ctx.Done()
		return nil, fmt.Errorf("scripted transport: %w", ctx.Err())
	case answer.err != nil:
		return nil, answer.err
	}
	header := answer.header
	if header == nil {
		header = http.Header{}
	}
	s.mu.Lock()
	s.opened++
	s.mu.Unlock()
	return &http.Response{
		StatusCode: answer.status,
		Header:     header,
		Body:       &trackedBody{transport: s, r: bytes.NewReader(answer.body), errAfter: answer.bodyErrAfter, block: answer.bodyBlock, done: ctx.Done(), err: ctx.Err},
		Request:    req,
	}, nil
}

// requests returns the requests received so far.
func (s *scriptedTransport) requests() []recordedRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedRequest(nil), s.reqs...)
}

// waitForRequests blocks until at least n requests have been received.
func (s *scriptedTransport) waitForRequests(t *testing.T, n int) {
	t.Helper()
	s.changed.waitUntil(t, func() bool { return len(s.requests()) >= n })
}

// bodies returns how many response bodies were opened and closed.
func (s *scriptedTransport) bodies() (opened, closed int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opened, s.closed
}

// trackedBody is a response body that reports its Close to the transport and can fail or block
// its read as scripted.
type trackedBody struct {
	transport *scriptedTransport
	r         *bytes.Reader
	errAfter  int
	block     bool
	done      <-chan struct{}
	err       func() error
	read      int
	isClosed  atomic.Bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	if b.block {
		<-b.done
		return 0, fmt.Errorf("scripted body: %w", b.err())
	}
	if b.errAfter > 0 {
		if b.read >= b.errAfter {
			return 0, errScriptedBodyRead
		}
		p = p[:min(len(p), b.errAfter-b.read)]
	}
	n, err := b.r.Read(p)
	b.read += n
	return n, err //nolint:wrapcheck // the io.Reader contract: io.EOF must be returned unwrapped
}

func (b *trackedBody) Close() error {
	if b.isClosed.Swap(true) {
		return nil
	}
	b.transport.mu.Lock()
	b.transport.closed++
	b.transport.mu.Unlock()
	return nil
}

// immediateTimer is a retry timer that has already fired.
type immediateTimer struct {
	ch      chan time.Time
	stopped atomic.Bool
}

func (f *immediateTimer) C() <-chan time.Time { return f.ch }
func (f *immediateTimer) Stop()               { f.stopped.Store(true) }

// immediateTimers is a timerSource factory whose timers fire at once. It records every requested
// duration and every Stop, so waits cost no time and their bounds can still be checked.
type immediateTimers struct {
	mu        sync.Mutex
	requested []time.Duration
	timers    []*immediateTimer
}

func (f *immediateTimers) factory(d time.Duration) timerSource {
	timer := &immediateTimer{ch: make(chan time.Time, 1)}
	timer.ch <- time.Time{}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requested = append(f.requested, d)
	f.timers = append(f.timers, timer)
	return timer
}

func (f *immediateTimers) durations() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Duration(nil), f.requested...)
}

func (f *immediateTimers) allStopped() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, timer := range f.timers {
		if !timer.stopped.Load() {
			return false
		}
	}
	return true
}

// pinnedJitter is a randInt64N that always returns the low end (0) or the high end (k-1) of
// [0, k), and records each k.
type pinnedJitter struct {
	low bool

	mu sync.Mutex
	ks []int64
}

func newPinnedJitter(low bool) *pinnedJitter { return &pinnedJitter{low: low} }

func (p *pinnedJitter) int64N(k int64) int64 {
	p.mu.Lock()
	p.ks = append(p.ks, k)
	p.mu.Unlock()
	if p.low {
		return 0
	}
	return k - 1
}

func (p *pinnedJitter) calls() []int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int64(nil), p.ks...)
}

// newTestWebhookSender returns a sender on transport with immediate retry timers, low pinned jitter
// and fake per-try bounds.
func newTestWebhookSender(t *testing.T, transport *scriptedTransport) (webhookSender, *immediateTimers, *fakeRenewalBounds) {
	t.Helper()
	timers, bounds := &immediateTimers{}, newFakeRenewalBounds()
	return webhookSender{
		transport:      transport,
		newRetryTimer:  timers.factory,
		randInt64N:     newPinnedJitter(true).int64N,
		withTryTimeout: bounds.withBound,
	}, timers, bounds
}

// testExecutionTask is a claimed Task with no payload; taskWithPayload sets one.
var testExecutionTask = claimedTask{id: "task-1", attemptCount: 1, workflowID: "workflow-1", leaseToken: "lease-token-1"}

func taskWithPayload(payload string) claimedTask {
	task := testExecutionTask
	task.payload = []byte(payload)
	return task
}

// identityRedact is the redactor for tests that do not check redaction.
func identityRedact(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// startExecute runs execute on its own goroutine and returns the channel its result arrives on.
func startExecute(ctx context.Context, s webhookSender, task claimedTask, redact func(error) string) <-chan executionResult {
	result := make(chan executionResult, 1)
	go func() { result <- s.execute(ctx, task, redact) }()
	return result
}

// awaitExecution returns the result within 1 s (SC-004). The bound is a failure bound, not a sleep.
func awaitExecution(t *testing.T, result <-chan executionResult) executionResult {
	t.Helper()
	select {
	case r := <-result:
		return r
	case <-time.After(time.Second):
		t.Fatal("execution did not return within 1 s")
		return executionResult{}
	}
}
