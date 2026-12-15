package worker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cronos/internal/config"
	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// Listener test harness (research R-14). No sleeps and no real timers: every
// wait is on a channel, a broadcast or a signalCounter.
// ---------------------------------------------------------------------------

// The sentinel connection strings used for redaction checks. The second has a password with a
// space and an "@", so its userinfo, query and path escapes all differ.
const (
	sentinelURL             = "postgres://cronos:s3ntinel-Pa55@db.invalid/cronos"
	sentinelPassword        = "s3ntinel-Pa55"
	escapedSentinelURL      = "postgres://cronos:s3nt%20inel%40Pa55@db.invalid/cronos"
	escapedSentinelPassword = "s3nt inel@Pa55"
)

var (
	errFakeConnect   = errors.New("fake: connect failed")
	errFakeSubscribe = errors.New("fake: subscribe failed")
	errFakeWait      = errors.New("fake: wait failed")
	errFakeClose     = errors.New("fake: close failed")
)

const (
	msgEstablished = "worker listener established"
	msgFailed      = "worker listener failed"
	msgCloseFailed = "worker listener close failed"
	msgStopped     = "worker listener stopped"
)

// closeRecord is what fakeListenConn.Close saw on entry, for the bounded-close checks (R-09).
type closeRecord struct {
	entry       time.Time
	ctxErr      error
	deadline    time.Time
	hasDeadline bool
}

// fakeListenConn implements listenConn. Sending nil on notes delivers one notification; sending an
// error makes WaitForNotification fail with it. notes is unbuffered, so a send completes only when
// the listener has received it.
type fakeListenConn struct {
	execErr   error
	blockExec bool
	closeErr  error
	onClose   func()

	notes       chan error
	waitEntries *signalCounter
	execEntered chan struct{}
	closed      chan struct{}
	closes      atomic.Int32
	connector   *fakeListenConnector

	mu       sync.Mutex
	execLog  []string
	closeLog []closeRecord
}

func newFakeListenConn() *fakeListenConn {
	return &fakeListenConn{
		notes:       make(chan error),
		waitEntries: newSignalCounter(),
		execEntered: make(chan struct{}),
		closed:      make(chan struct{}),
	}
}

func (c *fakeListenConn) Exec(ctx context.Context, sql string) error {
	c.mu.Lock()
	c.execLog = append(c.execLog, sql)
	first := len(c.execLog) == 1
	c.mu.Unlock()
	if first {
		close(c.execEntered)
	}
	if c.blockExec {
		<-ctx.Done()
		return fmt.Errorf("fake exec: %w", ctx.Err())
	}
	return c.execErr
}

func (c *fakeListenConn) WaitForNotification(ctx context.Context) error {
	c.waitEntries.Add(1)
	select {
	case err := <-c.notes:
		return err
	case <-ctx.Done():
		return fmt.Errorf("fake wait: %w", ctx.Err())
	}
}

func (c *fakeListenConn) Close(ctx context.Context) error {
	rec := closeRecord{entry: time.Now(), ctxErr: ctx.Err()}
	rec.deadline, rec.hasDeadline = ctx.Deadline()
	c.mu.Lock()
	c.closeLog = append(c.closeLog, rec)
	c.mu.Unlock()
	if c.closes.Add(1) == 1 {
		if c.onClose != nil {
			c.onClose()
		}
		if c.connector != nil {
			c.connector.open.Add(-1)
		}
		close(c.closed)
	}
	return c.closeErr
}

// waitForWaitCount blocks until WaitForNotification has been entered n times on this connection.
func (c *fakeListenConn) waitForWaitCount(t *testing.T, n int64) {
	t.Helper()
	c.waitEntries.waitAtLeast(t, n)
}

func (c *fakeListenConn) execs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.execLog)
}

func (c *fakeListenConn) closeRecords() []closeRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.closeLog)
}

// connectStep scripts one connect call: a connection, an error, or a block until ctx ends.
type connectStep struct {
	conn  *fakeListenConn
	err   error
	block bool
}

// fakeListenConnector implements the listener's connect seam from a queue of steps. With no step
// left it returns defaultErr, or blocks until ctx ends when defaultErr is nil.
type fakeListenConnector struct {
	defaultErr error

	attempts   *signalCounter
	stopMarked atomic.Bool
	afterStop  atomic.Int32
	open       atomic.Int32
	openHigh   atomic.Int32

	mu          sync.Mutex
	steps       []connectStep
	connStrings []string
	opened      []*fakeListenConn
}

func newFakeListenConnector(steps ...connectStep) *fakeListenConnector {
	return &fakeListenConnector{attempts: newSignalCounter(), steps: steps}
}

func (f *fakeListenConnector) connect(ctx context.Context, connString string) (listenConn, error) {
	if f.stopMarked.Load() {
		f.afterStop.Add(1)
	}
	f.mu.Lock()
	f.connStrings = append(f.connStrings, connString)
	var step connectStep
	switch {
	case len(f.steps) > 0:
		step, f.steps = f.steps[0], f.steps[1:]
	case f.defaultErr != nil:
		step.err = f.defaultErr
	default:
		step.block = true
	}
	if step.conn != nil {
		step.conn.connector = f
		f.opened = append(f.opened, step.conn)
	}
	f.mu.Unlock()
	if step.conn != nil {
		n := f.open.Add(1)
		for {
			high := f.openHigh.Load()
			if n <= high || f.openHigh.CompareAndSwap(high, n) {
				break
			}
		}
	}
	f.attempts.Add(1)
	switch {
	case step.block:
		<-ctx.Done()
		return nil, fmt.Errorf("fake connect: %w", ctx.Err())
	case step.err != nil:
		return nil, step.err
	default:
		return step.conn, nil
	}
}

// markStop records that the test is about to raise the stop signal: any later attempt is counted.
func (f *fakeListenConnector) markStop() { f.stopMarked.Store(true) }

func (f *fakeListenConnector) conns() []*fakeListenConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.opened)
}

func (f *fakeListenConnector) connectStrings() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.connStrings)
}

// fakeRetryTimer is one retry timer, fired by hand.
type fakeRetryTimer struct {
	ch      chan time.Time
	stopped atomic.Bool
}

func (f *fakeRetryTimer) C() <-chan time.Time { return f.ch }
func (f *fakeRetryTimer) Stop()               { f.stopped.Store(true) }

// fakeRetryTimers is the listener's retry-timer factory. It records each requested duration.
type fakeRetryTimers struct {
	created  *signalCounter
	onCreate func()

	mu        sync.Mutex
	durations []time.Duration
	timers    []*fakeRetryTimer
}

func newFakeRetryTimers() *fakeRetryTimers {
	return &fakeRetryTimers{created: newSignalCounter()}
}

func (f *fakeRetryTimers) factory(d time.Duration) timerSource {
	timer := &fakeRetryTimer{ch: make(chan time.Time, 1)}
	f.mu.Lock()
	f.durations = append(f.durations, d)
	f.timers = append(f.timers, timer)
	hook := f.onCreate
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.created.Add(1)
	return timer
}

// waitCreated blocks until n retry timers have been created.
func (f *fakeRetryTimers) waitCreated(t *testing.T, n int64) {
	t.Helper()
	f.created.waitAtLeast(t, n)
}

// fire fires the most recently created timer.
func (f *fakeRetryTimers) fire() {
	f.mu.Lock()
	timer := f.timers[len(f.timers)-1]
	f.mu.Unlock()
	timer.ch <- time.Time{}
}

func (f *fakeRetryTimers) duration(i int) time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.durations[i]
}

func (f *fakeRetryTimers) allStopped() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, timer := range f.timers {
		if !timer.stopped.Load() {
			return false
		}
	}
	return true
}

// listenerTestDaemon is a production Daemon (New) whose listener keeps the production wake channel
// and uses fake connect, retry-timer and jitter seams, with the S-12 ticker, drain timer, dispatch
// recorder and recording logger.
type listenerTestDaemon struct {
	*testDaemon
	connector *fakeListenConnector
	timers    *fakeRetryTimers
	cfg       *config.Config
}

func newListenerTestDaemon(t *testing.T, pools *db.Pools, steps ...connectStep) *listenerTestDaemon {
	t.Helper()
	return newListenerTestDaemonURL(t, pools, sentinelURL, steps...)
}

func newListenerTestDaemonURL(t *testing.T, pools *db.Pools, connString string, steps ...connectStep) *listenerTestDaemon {
	t.Helper()
	logger, logs := newRecordingLogger()
	td := &testDaemon{
		d:      New(),
		ticker: newFakeTicker(),
		drain:  newFakeDrainTimer(),
		rec:    newDispatchRecorder(),
		logger: logger,
		logs:   logs,
	}
	if td.d.listener == nil {
		t.Fatal("production listener not wired into New")
	}
	td.d.newSweepTicker = td.ticker.factory()
	td.d.newDrainTimer = td.drain.factory()
	td.d.onWake = td.rec.wakeHandler()
	td.d.onSweep = td.rec.sweepHandler()
	td.d.newBackoffScanTicker = nil
	td.d.newReaperTicker = nil
	l := &listenerTestDaemon{
		testDaemon: td,
		connector:  newFakeListenConnector(steps...),
		timers:     newFakeRetryTimers(),
		cfg:        validConfig(),
	}
	l.cfg.DatabaseURL = connString
	td.d.listener.connect = l.connector.connect
	td.d.listener.newRetryTimer = l.timers.factory
	td.d.listener.randInt64N = func(int64) int64 { return 0 }
	if err := td.d.Init(l.cfg, pools, logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return l
}

// start runs the daemon under a cancellable child of t.Context().
func (l *listenerTestDaemon) start(t *testing.T) (cancel context.CancelFunc, result <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	return cancel, startRun(ctx, t, l.testDaemon)
}

// stop cancels the root and requires Run to return nil.
func (l *listenerTestDaemon) stop(t *testing.T, cancel context.CancelFunc, result <-chan error) {
	t.Helper()
	l.connector.markStop()
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
}

// expectDispatch requires the next dispatch to be want.
func (l *listenerTestDaemon) expectDispatch(t *testing.T, want string) {
	t.Helper()
	if got := <-l.rec.dispatched; got != want {
		t.Fatalf("dispatched %q, want %q", got, want)
	}
}

// awaitEstablished waits for the k-th establishment entry and its establishment wake dispatch.
func (l *listenerTestDaemon) awaitEstablished(t *testing.T, k int) {
	t.Helper()
	l.logs.waitForMessageCount(t, msgEstablished, k)
	l.expectDispatch(t, "wake")
}

// failWaitAndReconnect fails the first connection's wait, fires the retry timer, and waits for
// the second establishment and its wake.
func (l *listenerTestDaemon) failWaitAndReconnect(t *testing.T, conn *fakeListenConn) {
	t.Helper()
	next := l.timers.created.Load() + 1
	conn.notes <- errFakeWait
	l.timers.waitCreated(t, next)
	l.timers.fire()
	l.awaitEstablished(t, 2)
}

// assertReleased checks SC-005 after Run returned: every opened connection closed exactly once, no
// daemon goroutine left, every retry timer stopped, no attempt after the stop, wake source open.
func (l *listenerTestDaemon) assertReleased(t *testing.T) {
	t.Helper()
	for i, c := range l.connector.conns() {
		if n := c.closes.Load(); n != 1 {
			t.Errorf("connection %d closed %d times, want 1", i, n)
		}
	}
	if n := l.d.liveGoroutines.Load(); n != 0 {
		t.Errorf("liveGoroutines = %d after Run returned, want 0", n)
	}
	if !l.timers.allStopped() {
		t.Error("a retry timer was not stopped")
	}
	if n := l.connector.afterStop.Load(); n != 0 {
		t.Errorf("%d connection attempts after the stop, want 0", n)
	}
	assertWakeSourceOpen(t, l.d)
}

// assertWakeSourceOpen checks, without blocking, that the wake source is not closed. Call it only
// while nothing else sends on or receives from the wake source.
func assertWakeSourceOpen(t *testing.T, d *Daemon) {
	t.Helper()
	select {
	case _, ok := <-d.listener.wake:
		if !ok {
			t.Fatal("wake source closed")
		}
		d.listener.wake <- struct{}{} // put back the pending wake
	default:
	}
}

// assertNoListenerActivity checks that the listener made no connection attempt and wrote no entry.
func assertNoListenerActivity(t *testing.T, connector *fakeListenConnector, logs *logStore) {
	t.Helper()
	if n := connector.attempts.Load(); n != 0 {
		t.Errorf("%d listener connection attempts, want 0", n)
	}
	if entries := listenerEntries(logs); len(entries) != 0 {
		t.Errorf("listener entries %+v, want none", entries)
	}
}

func listenerEntries(logs *logStore) []recordedEntry {
	var out []recordedEntry
	for _, e := range logs.snapshot() {
		if strings.HasPrefix(e.msg, "worker listener") {
			out = append(out, e)
		}
	}
	return out
}

func assertRunning(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		t.Fatalf("Run returned %v while the listener was failing", err)
	default:
	}
}

// eventSequence records the global order of close, warning and timer creation (FR-009).
type eventSequence struct {
	mu     sync.Mutex
	events []string
}

func (s *eventSequence) add(e string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, e)
}

func (s *eventSequence) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

// ---------------------------------------------------------------------------
// Redaction (TC-82).
// ---------------------------------------------------------------------------

func TestNewRedactor(t *testing.T) {
	tests := []struct {
		name       string
		connString string
		in         string
		want       string
	}{
		{"full URL", sentinelURL, "dial " + sentinelURL + " failed", "dial [REDACTED] failed"},
		{"raw password", sentinelURL, "password " + sentinelPassword + " rejected", "password [REDACTED] rejected"},
		{"unrelated text", sentinelURL, "connection refused", "connection refused"},
		{"escaped full URL", escapedSentinelURL, "dial " + escapedSentinelURL, "dial [REDACTED]"},
		{"escaped raw password", escapedSentinelURL, "pw=" + escapedSentinelPassword + ";", "pw=[REDACTED];"},
		{"escaped userinfo form", escapedSentinelURL, "u:s3nt%20inel%40Pa55@h", "u:[REDACTED]@h"},
		{"escaped query form", escapedSentinelURL, "?password=s3nt+inel%40Pa55", "?password=[REDACTED]"},
		{"escaped path form", escapedSentinelURL, "/s3nt%20inel@Pa55/", "/[REDACTED]/"},
		{
			"pgx-rejected URL falls back to net/url",
			"postgres://cronos:" + sentinelPassword + "@db.invalid/cronos?sslmode=bogus",
			"auth " + sentinelPassword, "auth [REDACTED]",
		},
		{"empty connection string", "", "connection refused", "connection refused"},
		{"no password", "postgres://cronos@db.invalid/cronos", "dial postgres://cronos@db.invalid/cronos", "dial [REDACTED]"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := newRedactor(tc.connString)(tc.in); got != tc.want {
				t.Errorf("redact(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// User Story 1: a notification wakes the Worker (TC-76, TC-77, TC-78, TC-83).
// ---------------------------------------------------------------------------

// TestListener_EachNotificationWakes checks one dispatch per notification while idle. The
// listenConn seam carries no payload (R-03), so payload independence holds by construction; real
// payloads are checked in TestListenerIntegration_CommittedNotificationWakes.
func TestListener_EachNotificationWakes(t *testing.T) {
	pools, _, _ := testPools(t)
	conn := newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: conn})
	cancel, result := l.start(t)
	l.awaitEstablished(t, 1)
	const notifications = 5
	for range notifications {
		conn.notes <- nil
		l.expectDispatch(t, "wake")
	}
	l.stop(t, cancel, result)
	if n := l.rec.sweeps.Load(); n != 0 {
		t.Errorf("sweeps = %d, want 0", n)
	}
	if n := l.rec.wakes.Load(); n != notifications+1 {
		t.Errorf("wakes = %d, want %d (establishment + one per notification)", n, notifications+1)
	}
}

func TestListener_DedicatedConnectionOutsidePools(t *testing.T) {
	pools, mainConn, heartbeatConn := testPools(t)
	first, second := newFakeListenConn(), newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: first}, connectStep{conn: second})
	cancel, result := l.start(t)
	l.awaitEstablished(t, 1)
	l.failWaitAndReconnect(t, first)
	l.stop(t, cancel, result)

	if n := mainConn.connects.Load() + heartbeatConn.connects.Load(); n != 0 {
		t.Errorf("pools dialed %d times, want 0", n)
	}
	if n := l.connector.openHigh.Load(); n > 1 {
		t.Errorf("open listener connections peaked at %d, want ≤ 1", n)
	}
	got := l.connector.connectStrings()
	if len(got) != 2 {
		t.Fatalf("connect called %d times, want 2", len(got))
	}
	for i, s := range got {
		if s != l.cfg.DatabaseURL {
			t.Errorf("connect %d got connection string %q, want cfg.DatabaseURL", i, s)
		}
	}
	// A closed *sql.DB reports "database is closed"; an open one dials and gets the test error.
	for name, pool := range map[string]interface{ PingContext(context.Context) error }{
		"Main": pools.Main, "Heartbeat": pools.Heartbeat,
	} {
		if err := pool.PingContext(t.Context()); !errors.Is(err, errTestConnect) {
			t.Errorf("%s pool ping = %v, want the open pool's dial error (pool closed?)", name, err)
		}
	}
}

func TestListener_SubscribesOnlyTaskEligible(t *testing.T) {
	pools, _, _ := testPools(t)
	first, second := newFakeListenConn(), newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: first}, connectStep{conn: second})
	cancel, result := l.start(t)
	l.awaitEstablished(t, 1)
	l.failWaitAndReconnect(t, first)
	l.stop(t, cancel, result)
	for i, c := range []*fakeListenConn{first, second} {
		if got := c.execs(); !slices.Equal(got, []string{"LISTEN task_eligible"}) {
			t.Errorf("connection %d executed %q, want exactly [LISTEN task_eligible]", i, got)
		}
	}
}

func TestListener_IdleBlocksWithoutPolling(t *testing.T) {
	pools, _, _ := testPools(t)
	conn := newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: conn})
	cancel, result := l.start(t)
	l.awaitEstablished(t, 1)
	conn.waitForWaitCount(t, 1)
	l.stop(t, cancel, result)
	// Stopping ends the one outstanding wait without re-entering it, so any polling while idle
	// would show up as a count above 1.
	if n := conn.waitEntries.Load(); n != 1 {
		t.Errorf("WaitForNotification entered %d times while idle, want 1", n)
	}
	if n := len(conn.execs()); n != 1 {
		t.Errorf("%d statements executed, want 1", n)
	}
	if n := l.timers.created.Load(); n != 0 {
		t.Errorf("%d retry timers created, want 0", n)
	}
}

func TestListener_EstablishmentWake(t *testing.T) {
	pools, _, _ := testPools(t)

	t.Run("first connection", func(t *testing.T) {
		conn := newFakeListenConn()
		l := newListenerTestDaemon(t, pools, connectStep{conn: conn})
		cancel, result := l.start(t)
		l.awaitEstablished(t, 1)
		conn.waitForWaitCount(t, 1)
		l.stop(t, cancel, result)
		if n := l.rec.wakes.Load(); n != 1 {
			t.Errorf("wakes = %d with no notification, want 1", n)
		}
	})

	t.Run("reconnection", func(t *testing.T) {
		first, second := newFakeListenConn(), newFakeListenConn()
		l := newListenerTestDaemon(t, pools, connectStep{conn: first}, connectStep{conn: second})
		cancel, result := l.start(t)
		l.awaitEstablished(t, 1)
		l.failWaitAndReconnect(t, first)
		second.waitForWaitCount(t, 1)
		l.stop(t, cancel, result)
		if n := l.rec.wakes.Load(); n != 2 {
			t.Errorf("wakes = %d with no notification, want 2 (one per establishment)", n)
		}
	})
}

func TestDaemonNew_UsesListenerAsWakeSource(t *testing.T) {
	d := New()
	if d.listener == nil {
		t.Fatal("New did not set the listener")
	}
	if d.wake != d.listener.wake {
		t.Error("the wake source is not the listener's channel")
	}
	if n := cap(d.listener.wake); n != 1 {
		t.Errorf("wake source capacity = %d, want 1", n)
	}
	if !d.listenerOwnsWakeSource() {
		t.Error("listenerOwnsWakeSource() = false for a production Daemon")
	}
}

func TestDaemonRun_ReplacedWakeSourceStartsNoListener(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools) // replaces d.wake with its own channel
	connector := newFakeListenConnector(connectStep{conn: newFakeListenConn()})
	td.d.listener.connect = connector.connect
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	td.ticker.fire()
	if got := <-td.rec.dispatched; got != "sweep" {
		t.Fatalf("dispatched %q, want sweep", got)
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	assertNoListenerActivity(t, connector, td.logs)
}

// ---------------------------------------------------------------------------
// User Story 2: bursts are absorbed (TC-76, SC-002).
// ---------------------------------------------------------------------------

func TestListener_BurstCoalescedWhileHandlerBlocked(t *testing.T) {
	pools, _, _ := testPools(t)
	const trials, burst = 100, 10_000
	for trial := range trials {
		conn := newFakeListenConn()
		l := newListenerTestDaemon(t, pools, connectStep{conn: conn})
		b := newBlockingHandler(l.d)
		l.d.onWake = func(ctx context.Context) {
			b.handle(ctx)
			l.rec.wakes.Add(1)
			l.rec.dispatched <- "wake"
		}
		cancel, result := l.start(t)
		<-b.entered // the handler is blocked on the establishment wake

		// notes is unbuffered: each send completes only once the listener has received it, so all
		// of them completing while the handler is blocked proves the listener never blocked.
		for range burst {
			conn.notes <- nil
		}
		conn.waitForWaitCount(t, burst+1) // the last notification's wake send has finished
		if n := len(l.d.wake); n != 1 {
			t.Fatalf("trial %d: %d pending wakes after the burst, want 1", trial, n)
		}

		close(b.release)
		l.expectDispatch(t, "wake") // the blocked establishment dispatch returns
		l.expectDispatch(t, "wake") // exactly one further dispatch for the whole burst
		if n := len(l.d.wake); n != 0 {
			t.Fatalf("trial %d: %d pending wakes after the coalesced dispatch, want 0", trial, n)
		}
		l.stop(t, cancel, result)
		if n := b.calls.Load(); n != 2 {
			t.Fatalf("trial %d: %d wake dispatches, want 2", trial, n)
		}
		if n := len(l.rec.dispatched); n != 0 {
			t.Fatalf("trial %d: %d extra dispatches, want 0", trial, n)
		}
	}
}

// ---------------------------------------------------------------------------
// User Story 3: recovery after a lost connection (TC-78, TC-79, TC-80, TC-82).
// ---------------------------------------------------------------------------

func TestListener_RetrySchedule(t *testing.T) {
	nominals := []time.Duration{
		1 * time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second,
		16 * time.Second, 30 * time.Second, 30 * time.Second,
	}
	for i, want := range nominals {
		if got := nominalRetryDelay(i + 1); got != want {
			t.Errorf("nominalRetryDelay(%d) = %s, want %s", i+1, got, want)
		}
	}
	if got := nominalRetryDelay(math.MaxInt); got != 30*time.Second {
		t.Errorf("nominalRetryDelay(MaxInt) = %s, want 30s", got)
	}

	t.Run("jitter bounds", func(t *testing.T) {
		var arg int64
		low := &listener{randInt64N: func(n int64) int64 { arg = n; return 0 }}
		high := &listener{randInt64N: func(n int64) int64 { return n - 1 }}
		for i, nominal := range nominals {
			if got := low.retryDelay(i + 1); got != nominal/2 {
				t.Errorf("retryDelay(%d) with jitter 0 = %s, want %s", i+1, got, nominal/2)
			}
			if want := int64(nominal-nominal/2) + 1; arg != want {
				t.Errorf("randInt64N argument for failure %d = %d, want %d", i+1, arg, want)
			}
			if got := high.retryDelay(i + 1); got != nominal {
				t.Errorf("retryDelay(%d) with maximal jitter = %s, want %s", i+1, got, nominal)
			}
		}
	})

	t.Run("through Run", func(t *testing.T) {
		pools, _, _ := testPools(t)
		steps := make([]connectStep, 0, len(nominals)+1)
		for range nominals {
			steps = append(steps, connectStep{err: errFakeConnect})
		}
		conn := newFakeListenConn()
		steps = append(steps, connectStep{conn: conn})
		l := newListenerTestDaemon(t, pools, steps...)
		var calls atomic.Int32
		l.d.listener.randInt64N = func(n int64) int64 { // alternate the two ends of the range
			if calls.Add(1)%2 == 1 {
				return 0
			}
			return n - 1
		}
		expect := func(i int, nominal time.Duration) {
			t.Helper()
			want := nominal / 2
			if i%2 == 1 {
				want = nominal
			}
			if got := l.timers.duration(i); got != want {
				t.Errorf("retry %d delay = %s, want %s (nominal %s)", i+1, got, want, nominal)
			}
		}
		cancel, result := l.start(t)
		for i, nominal := range nominals {
			l.timers.waitCreated(t, int64(i+1))
			expect(i, nominal)
			l.timers.fire()
		}
		l.awaitEstablished(t, 1)
		conn.notes <- errFakeWait
		l.timers.waitCreated(t, int64(len(nominals)+1))
		expect(len(nominals), time.Second) // reset on establishment (FR-010)
		l.stop(t, cancel, result)
	})
}

func TestListener_RetriesAfterFailureAtEachStage(t *testing.T) {
	pools, _, _ := testPools(t)
	tests := []struct {
		name    string
		first   func() (connectStep, *fakeListenConn)
		trigger func(t *testing.T, l *listenerTestDaemon, conn *fakeListenConn)
		want    []string
		reEst   int
	}{
		{
			name:  stageConnect,
			first: func() (connectStep, *fakeListenConn) { return connectStep{err: errFakeConnect}, nil },
			want:  []string{"warn", "timer"},
			reEst: 1,
		},
		{
			name: stageSubscribe,
			first: func() (connectStep, *fakeListenConn) {
				c := newFakeListenConn()
				c.execErr = errFakeSubscribe
				return connectStep{conn: c}, c
			},
			want:  []string{"close", "warn", "timer"},
			reEst: 1,
		},
		{
			name: stageWait,
			first: func() (connectStep, *fakeListenConn) {
				c := newFakeListenConn()
				return connectStep{conn: c}, c
			},
			trigger: func(t *testing.T, l *listenerTestDaemon, conn *fakeListenConn) {
				t.Helper()
				l.awaitEstablished(t, 1)
				conn.notes <- errFakeWait
			},
			want:  []string{"close", "warn", "timer"},
			reEst: 2,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			step, conn := tc.first()
			l := newListenerTestDaemon(t, pools, step, connectStep{conn: newFakeListenConn()})
			seq := &eventSequence{}
			if conn != nil {
				conn.onClose = func() { seq.add("close") }
			}
			l.logs.onMessage(msgFailed, func() { seq.add("warn") })
			l.timers.onCreate = func() { seq.add("timer") }

			cancel, result := l.start(t)
			if tc.trigger != nil {
				tc.trigger(t, l, conn)
			}
			l.timers.waitCreated(t, 1)
			if got := seq.snapshot(); !slices.Equal(got, tc.want) {
				t.Errorf("order %v, want %v (close, then warning, then retry timer)", got, tc.want)
			}
			warn := l.logs.waitForMessage(t, msgFailed)
			if warn.attrs["stage"] != tc.name {
				t.Errorf("stage = %v, want %q", warn.attrs["stage"], tc.name)
			}
			if s, ok := warn.attrs["error"].(string); !ok || s == "" {
				t.Errorf("error attribute = %#v, want a non-empty string", warn.attrs["error"])
			}
			if warn.attrs["retry_delay"] != l.timers.duration(0) {
				t.Errorf("retry_delay = %v, want the timer's %s", warn.attrs["retry_delay"], l.timers.duration(0))
			}

			l.timers.fire()
			l.awaitEstablished(t, tc.reEst)
			assertRunning(t, result)
			waitLoopRunning(t, l.testDaemon)
			l.ticker.fire()
			l.expectDispatch(t, "sweep")
			l.stop(t, cancel, result)
		})
	}
}

func TestListener_UnreachableAtStartKeepsRunning(t *testing.T) {
	pools, _, _ := testPools(t)
	l := newListenerTestDaemon(t, pools)
	l.connector.defaultErr = errFakeConnect
	cancel, result := l.start(t)
	const retries = 3
	for k := int64(1); k <= retries; k++ {
		l.connector.attempts.waitAtLeast(t, k)
		l.timers.waitCreated(t, k)
		l.timers.fire()
	}
	l.connector.attempts.waitAtLeast(t, retries+1)
	assertRunning(t, result)
	waitLoopRunning(t, l.testDaemon)
	l.ticker.fire()
	l.expectDispatch(t, "sweep")
	l.stop(t, cancel, result)
	l.assertReleased(t)
}

func TestListener_LogEntries(t *testing.T) {
	pools, _, _ := testPools(t)
	first, second := newFakeListenConn(), newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: first}, connectStep{conn: second})
	cancel, result := l.start(t)
	l.awaitEstablished(t, 1)
	for range 5 {
		first.notes <- nil
		l.expectDispatch(t, "wake")
	}
	l.failWaitAndReconnect(t, first)
	l.stop(t, cancel, result)

	entries := listenerEntries(l.logs)
	wantMsgs := []string{msgEstablished, msgFailed, msgEstablished, msgStopped}
	gotMsgs := make([]string, 0, len(entries))
	for _, e := range entries {
		gotMsgs = append(gotMsgs, e.msg)
	}
	if !slices.Equal(gotMsgs, wantMsgs) {
		t.Fatalf("listener entries %q, want %q", gotMsgs, wantMsgs)
	}
	for _, e := range entries {
		switch e.msg {
		case msgEstablished:
			if e.level.String() != "INFO" || len(e.attrs) != 1 || e.attrs["channel"] != "task_eligible" {
				t.Errorf("established entry %s %v, want INFO channel=task_eligible", e.level, e.attrs)
			}
		case msgFailed:
			_, isString := e.attrs["error"].(string)
			_, isDuration := e.attrs["retry_delay"].(time.Duration)
			if e.level.String() != "WARN" || len(e.attrs) != 3 || e.attrs["stage"] != stageWait || !isString || !isDuration {
				t.Errorf("failed entry %s %#v, want WARN stage, error string, retry_delay duration", e.level, e.attrs)
			}
		case msgStopped:
			if e.level.String() != "INFO" || len(e.attrs) != 0 {
				t.Errorf("stopped entry %s %v, want INFO with no attributes", e.level, e.attrs)
			}
		}
	}
	// Besides the listener's four, only the S-12 loop entries: none per notification.
	if n := len(l.logs.snapshot()); n != len(wantMsgs)+3 {
		t.Errorf("%d entries in total, want %d (listener + loop started/stop observed/loop stopped)", n, len(wantMsgs)+3)
	}
}

func TestListener_RedactsCredentials(t *testing.T) {
	pools, _, _ := testPools(t)
	tests := []struct {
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
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			leak := strings.Join(tc.forms, " | ")
			closeErr := fmt.Errorf("%w: %s", errFakeClose, leak)
			subscribeFails := newFakeListenConn()
			subscribeFails.execErr = fmt.Errorf("%w: %s", errFakeSubscribe, leak)
			subscribeFails.closeErr = closeErr
			waitFails := newFakeListenConn()
			waitFails.closeErr = closeErr
			l := newListenerTestDaemonURL(t, pools, tc.connString,
				connectStep{err: fmt.Errorf("%w: %s", errFakeConnect, leak)},
				connectStep{conn: subscribeFails},
				connectStep{conn: waitFails},
				connectStep{conn: newFakeListenConn()})
			cancel, result := l.start(t)
			l.timers.waitCreated(t, 1) // connect failed
			l.timers.fire()
			l.timers.waitCreated(t, 2) // subscribe failed
			l.timers.fire()
			l.awaitEstablished(t, 1)
			waitFails.notes <- fmt.Errorf("%w: %s", errFakeWait, leak)
			l.timers.waitCreated(t, 3)
			l.timers.fire()
			l.awaitEstablished(t, 2)
			l.stop(t, cancel, result)

			if n := l.logs.countMessage(msgCloseFailed); n != 2 {
				t.Errorf("%d close-failure warnings, want 2 (one per failing close)", n)
			}
			if n := l.logs.countMessage(msgFailed); n != 3 {
				t.Errorf("%d failure warnings, want 3", n)
			}
			for _, e := range l.logs.snapshot() {
				texts := []string{e.msg}
				for _, v := range e.attrs {
					texts = append(texts, fmt.Sprint(v))
				}
				for _, text := range texts {
					for _, form := range tc.forms {
						if strings.Contains(text, form) {
							t.Errorf("entry %q leaks %q in %q", e.msg, form, text)
						}
					}
				}
				if e.msg == msgFailed || e.msg == msgCloseFailed {
					if s, _ := e.attrs["error"].(string); !strings.Contains(s, "[REDACTED]") {
						t.Errorf("entry %q error %q lacks [REDACTED]", e.msg, s)
					}
				}
			}
		})
	}
}

func TestListener_CloseFailure(t *testing.T) {
	pools, _, _ := testPools(t)

	failureThenRetry := func(t *testing.T, failing *fakeListenConn, trigger func(l *listenerTestDaemon)) {
		t.Helper()
		failing.closeErr = errFakeClose
		l := newListenerTestDaemon(t, pools, connectStep{conn: failing}, connectStep{conn: newFakeListenConn()})
		cancel, result := l.start(t)
		trigger(l)
		l.timers.waitCreated(t, 1)
		entries := listenerEntries(l.logs)
		closeIdx := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgCloseFailed })
		failIdx := slices.IndexFunc(entries, func(e recordedEntry) bool { return e.msg == msgFailed })
		if n := l.logs.countMessage(msgCloseFailed); n != 1 {
			t.Errorf("%d close-failure warnings, want 1", n)
		}
		if closeIdx < 0 || failIdx < closeIdx {
			t.Errorf("close-failure warning at %d, failure warning at %d; want close first", closeIdx, failIdx)
		}
		if d := l.timers.duration(0); d < 500*time.Millisecond || d > time.Second {
			t.Errorf("first retry delay %s, want within [500ms, 1s]", d)
		}
		l.stop(t, cancel, result)
	}

	t.Run("after subscribe failure", func(t *testing.T) {
		c := newFakeListenConn()
		c.execErr = errFakeSubscribe
		failureThenRetry(t, c, func(*listenerTestDaemon) {})
	})

	t.Run("after wait failure", func(t *testing.T) {
		c := newFakeListenConn()
		failureThenRetry(t, c, func(l *listenerTestDaemon) {
			l.awaitEstablished(t, 1)
			c.notes <- errFakeWait
		})
	})

	t.Run("idle stop", func(t *testing.T) {
		c := newFakeListenConn()
		c.closeErr = errFakeClose
		l := newListenerTestDaemon(t, pools, connectStep{conn: c})
		cancel, result := l.start(t)
		l.awaitEstablished(t, 1)
		l.stop(t, cancel, result)
		if n := l.logs.countMessage(msgCloseFailed); n != 1 {
			t.Errorf("%d close-failure warnings, want 1", n)
		}
	})

	t.Run("drain bound expired", func(t *testing.T) {
		c := newFakeListenConn()
		c.closeErr = errFakeClose
		l := newListenerTestDaemon(t, pools, connectStep{conn: c})
		b := l.withBlockingWake()
		cancel, result := l.start(t)
		<-b.entered
		cancel()
		<-c.closed
		<-l.drain.created
		l.drain.fire()
		assertDeadlineError(t, <-result)
		if n := l.logs.countMessage(msgCloseFailed); n != 1 {
			t.Errorf("%d close-failure warnings, want 1", n)
		}
	})
}

// ---------------------------------------------------------------------------
// User Story 4: clean stop (TC-80, TC-81).
// ---------------------------------------------------------------------------

// stopScenario runs one stop path end to end and checks its own outcome and SC-005's release
// conditions, so TestListener_StopPathTrials can repeat it.
type stopScenario struct {
	name string
	run  func(t *testing.T, pools *db.Pools)
}

var stopStageScenarios = []stopScenario{
	{"connecting", func(t *testing.T, pools *db.Pools) {
		t.Helper()
		l := newListenerTestDaemon(t, pools, connectStep{block: true})
		cancel, result := l.start(t)
		l.connector.attempts.waitAtLeast(t, 1)
		stopAndCheck(t, l, cancel, result, 0)
	}},
	{"subscribing", func(t *testing.T, pools *db.Pools) {
		t.Helper()
		c := newFakeListenConn()
		c.blockExec = true
		l := newListenerTestDaemon(t, pools, connectStep{conn: c})
		cancel, result := l.start(t)
		<-c.execEntered
		stopAndCheck(t, l, cancel, result, 0)
	}},
	{"waiting", func(t *testing.T, pools *db.Pools) {
		t.Helper()
		c := newFakeListenConn()
		l := newListenerTestDaemon(t, pools, connectStep{conn: c})
		cancel, result := l.start(t)
		l.awaitEstablished(t, 1)
		c.waitForWaitCount(t, 1)
		stopAndCheck(t, l, cancel, result, 0)
	}},
	{"waiting to retry", func(t *testing.T, pools *db.Pools) {
		t.Helper()
		l := newListenerTestDaemon(t, pools, connectStep{err: errFakeConnect})
		cancel, result := l.start(t)
		l.timers.waitCreated(t, 1)
		stopAndCheck(t, l, cancel, result, 1)
	}},
}

// stopAndCheck cancels the root and checks the stop: Run returns nil, resources are released, the
// stopped entry is written once, and the failure warnings are exactly those written before the stop.
func stopAndCheck(t *testing.T, l *listenerTestDaemon, cancel context.CancelFunc, result <-chan error, failures int) {
	t.Helper()
	l.stop(t, cancel, result)
	l.assertReleased(t)
	if n := l.logs.countMessage(msgStopped); n != 1 {
		t.Errorf("%d stopped entries, want 1", n)
	}
	if n := l.logs.countMessage(msgFailed); n != failures {
		t.Errorf("%d failure warnings, want %d (none after the stop)", n, failures)
	}
}

func runAlreadyRaisedStop(t *testing.T, pools *db.Pools) {
	t.Helper()
	l := newListenerTestDaemon(t, pools, connectStep{conn: newFakeListenConn()})
	l.connector.markStop()
	if err := l.d.Run(cancelledContext()); err != nil {
		t.Fatalf("Run(cancelled) = %v, want nil", err)
	}
	assertNoListenerActivity(t, l.connector, l.logs)
	l.assertReleased(t)
}

func runShutdownWhileIdle(t *testing.T, pools *db.Pools) {
	t.Helper()
	c := newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: c})
	cancel, result := l.start(t)
	defer cancel()
	l.awaitEstablished(t, 1)
	l.connector.markStop()
	if err := l.d.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if n := c.closes.Load(); n != 1 {
		t.Errorf("connection closed %d times, want 1", n)
	}
	if n := l.logs.countMessage(msgCloseFailed); n != 0 {
		t.Errorf("%d close-failure warnings after a successful close, want 0", n)
	}
	l.assertReleased(t)
}

// runStopDuringDrain raises the stop while a handler is blocked and requires the listener's
// connection to close before the handler is released. A listener that waited for the drain would
// never close, so this would block until the test times out.
func runStopDuringDrain(t *testing.T, pools *db.Pools, viaShutdown bool) {
	t.Helper()
	c := newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: c})
	b := l.withBlockingWake()
	cancel, result := l.start(t)
	defer cancel()
	<-b.entered // blocked on the establishment wake
	l.connector.markStop()
	shutdownResult := make(chan error, 1)
	if viaShutdown {
		go func() { shutdownResult <- l.d.Shutdown(context.Background()) }()
	} else {
		cancel()
		shutdownResult <- nil
	}
	<-c.closed
	if n := c.closes.Load(); n != 1 {
		t.Errorf("connection closed %d times before release, want 1", n)
	}
	close(b.release)
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if err := <-shutdownResult; err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}
	l.assertReleased(t)
}

func TestListener_StopAtEachStage(t *testing.T) {
	pools, _, _ := testPools(t)
	for _, sc := range stopStageScenarios {
		t.Run(sc.name, func(t *testing.T) { sc.run(t, pools) })
	}
}

func TestListener_AlreadyRaisedStopStartsNothing(t *testing.T) {
	pools, _, _ := testPools(t)
	runAlreadyRaisedStop(t, pools)
}

func TestListener_NoAttemptBeforeRun(t *testing.T) {
	pools, _, _ := testPools(t)

	t.Run("Init alone", func(t *testing.T) {
		l := newListenerTestDaemon(t, pools, connectStep{conn: newFakeListenConn()})
		assertNoListenerActivity(t, l.connector, l.logs)
	})

	t.Run("Shutdown before Run", func(t *testing.T) {
		l := newListenerTestDaemon(t, pools, connectStep{conn: newFakeListenConn()})
		if err := l.d.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() = %v, want nil", err)
		}
		if err := l.d.Run(t.Context()); !errors.Is(err, ErrStopped) {
			t.Fatalf("Run() after Shutdown = %v, want ErrStopped", err)
		}
		assertNoListenerActivity(t, l.connector, l.logs)
	})
}

func TestListener_ShutdownWhileIdle(t *testing.T) {
	pools, _, _ := testPools(t)
	runShutdownWhileIdle(t, pools)
}

func TestListener_NeverClosesWakeSource(t *testing.T) {
	pools, _, _ := testPools(t)
	first, second := newFakeListenConn(), newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: first}, connectStep{conn: second})
	cancel, result := l.start(t)
	l.awaitEstablished(t, 1)
	l.failWaitAndReconnect(t, first)
	second.waitForWaitCount(t, 1)
	assertWakeSourceOpen(t, l.d) // after a failure and retry
	l.stop(t, cancel, result)
	assertWakeSourceOpen(t, l.d) // after the stop
}

func TestListener_CloseBoundedFromCloseStart(t *testing.T) {
	pools, _, _ := testPools(t)
	check := func(t *testing.T, c *fakeListenConn) {
		t.Helper()
		records := c.closeRecords()
		if len(records) != 1 {
			t.Fatalf("%d Close calls, want 1", len(records))
		}
		r := records[0]
		if r.ctxErr != nil {
			t.Errorf("close context already done on entry: %v (derived from the stop signal?)", r.ctxErr)
		}
		if !r.hasDeadline || !r.deadline.After(r.entry) || r.deadline.After(r.entry.Add(listenerCloseTimeout)) {
			t.Errorf("close deadline %v (set %t), want within (entry, entry+1s] of %v", r.deadline, r.hasDeadline, r.entry)
		}
	}

	t.Run("after a failure", func(t *testing.T) {
		c := newFakeListenConn()
		l := newListenerTestDaemon(t, pools, connectStep{conn: c})
		cancel, result := l.start(t)
		l.awaitEstablished(t, 1)
		c.notes <- errFakeWait
		<-c.closed
		l.stop(t, cancel, result)
		check(t, c)
	})

	t.Run("after root cancellation", func(t *testing.T) {
		c := newFakeListenConn()
		l := newListenerTestDaemon(t, pools, connectStep{conn: c})
		cancel, result := l.start(t)
		l.awaitEstablished(t, 1)
		l.stop(t, cancel, result)
		check(t, c)
	})
}

func TestListener_SuccessfulCloseWritesNoWarning(t *testing.T) {
	pools, _, _ := testPools(t)

	t.Run("root cancellation", func(t *testing.T) {
		l := newListenerTestDaemon(t, pools, connectStep{conn: newFakeListenConn()})
		cancel, result := l.start(t)
		l.awaitEstablished(t, 1)
		l.stop(t, cancel, result)
		if n := l.logs.countMessage(msgCloseFailed); n != 0 {
			t.Errorf("%d close-failure warnings, want 0", n)
		}
	})

	t.Run("Shutdown", func(t *testing.T) {
		runShutdownWhileIdle(t, pools)
	})
}

func TestListener_StopDuringDrainClosesBeforeRelease(t *testing.T) {
	pools, _, _ := testPools(t)
	t.Run("root cancellation", func(t *testing.T) { runStopDuringDrain(t, pools, false) })
	t.Run("Shutdown", func(t *testing.T) { runStopDuringDrain(t, pools, true) })
}

func TestListener_StopPathTrials(t *testing.T) {
	pools, _, _ := testPools(t)
	const trials = 1000
	scenarios := append(slices.Clone(stopStageScenarios),
		stopScenario{"already raised", runAlreadyRaisedStop},
		stopScenario{"Shutdown while idle", runShutdownWhileIdle},
		stopScenario{"drain with root cancellation", func(t *testing.T, pools *db.Pools) {
			t.Helper()
			runStopDuringDrain(t, pools, false)
		}},
		stopScenario{"drain with Shutdown", func(t *testing.T, pools *db.Pools) {
			t.Helper()
			runStopDuringDrain(t, pools, true)
		}},
	)
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			for range trials {
				sc.run(t, pools)
				if t.Failed() {
					return
				}
			}
		})
	}
}
