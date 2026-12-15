package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// BackoffScheduler wiring harness (019 research R-06, R-09). The scheduler runs in a test Daemon
// on a fake tick source, a recording scan seam and fakeRenewalBounds as its per-scan bound. No
// sleeps: every wait is on a channel, a signalCounter or the log store.
// TC-118: cadence, Main pool, bound, independence, overlap, failure, defaults, off switch.
// TC-119: start, stop precedence, shutdown before drain, every stop path, closed tick source.
// TC-120 (part 2): the FR-012 sequence and redaction through the running scheduler.
// ---------------------------------------------------------------------------

// schedTicker is the scheduler's fake tick source. Stop closes stoppedCh, so a test can wait for
// the scheduler goroutine's deferred Stop. onC, if set before Run, runs once, on the scheduler
// goroutine, the first time the scheduler evaluates C(): after its top-of-loop stop check and
// before its select polls. A test uses it to make the stop and a tick (or a closed source) ready
// together, so the select may take the tick and the post-receive stop checks run.
type schedTicker struct {
	*fakeTicker
	stopOnce  sync.Once
	stoppedCh chan struct{}
	calls     atomic.Int32
	onC       func()
	onCOnce   sync.Once
}

func (s *schedTicker) C() <-chan time.Time {
	if s.onC != nil {
		s.onCOnce.Do(s.onC)
	}
	return s.fakeTicker.C()
}

func newSchedTicker() *schedTicker {
	return &schedTicker{fakeTicker: newFakeTicker(), stoppedCh: make(chan struct{})}
}

func (s *schedTicker) Stop() {
	s.fakeTicker.Stop()
	s.stopOnce.Do(func() { close(s.stoppedCh) })
}

func (s *schedTicker) factory() func(time.Duration) timerSource {
	return func(d time.Duration) timerSource {
		if s.calls.Add(1) == 1 {
			s.interval = d
			close(s.created)
		}
		return s
	}
}

// tryFire sends a tick unless one is already pending, dropping it as time.Ticker does.
func (s *schedTicker) tryFire() bool {
	select {
	case s.ch <- time.Time{}:
		return true
	default:
		return false
	}
}

// scanCall is one call of the recording scan seam.
type scanCall struct {
	ctxDone     <-chan struct{}
	firedBefore int64 // ticks fired by the test before the scan started
}

// scanRecorder replaces Daemon.scanBackoff. respond answers call n (1-based); nil answers (0, nil).
type scanRecorder struct {
	respond func(ctx context.Context, call int) (int64, error)

	mu      sync.Mutex
	calls   []scanCall
	results []error

	fired       atomic.Int64
	started     *signalCounter
	finished    *signalCounter
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
}

func newScanRecorder(respond func(ctx context.Context, call int) (int64, error)) *scanRecorder {
	return &scanRecorder{respond: respond, started: newSignalCounter(), finished: newSignalCounter()}
}

func (r *scanRecorder) scan(ctx context.Context) (int64, error) {
	n := r.inFlight.Add(1)
	for {
		m := r.maxInFlight.Load()
		if n <= m || r.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	r.mu.Lock()
	r.calls = append(r.calls, scanCall{ctxDone: ctx.Done(), firedBefore: r.fired.Load()})
	call := len(r.calls)
	r.mu.Unlock()
	r.started.Add(1)

	var notified int64
	var err error
	if r.respond != nil {
		notified, err = r.respond(ctx, call)
	}
	r.mu.Lock()
	r.results = append(r.results, err)
	r.mu.Unlock()
	r.inFlight.Add(-1)
	r.finished.Add(1)
	return notified, err
}

func (r *scanRecorder) call(i int) scanCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[i]
}

func (r *scanRecorder) result(i int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.results[i]
}

// blockOnContext is a scan answer that blocks until the scan's context ends.
func blockOnContext(ctx context.Context) (int64, error) {
	<-ctx.Done()
	return 0, fmt.Errorf("test scan: %w", ctx.Err())
}

// schedHarness is a test Daemon with the scheduler re-enabled on fakes.
type schedHarness struct {
	*testDaemon
	scanTicker *schedTicker
	bounds     *fakeRenewalBounds
	scans      *scanRecorder
}

// enableScheduler re-enables the scheduler that newUninitTestDaemon disabled, on fakes.
func enableScheduler(td *testDaemon, respond func(ctx context.Context, call int) (int64, error)) *schedHarness {
	h := &schedHarness{testDaemon: td, scanTicker: newSchedTicker(), bounds: newFakeRenewalBounds(), scans: newScanRecorder(respond)}
	td.d.newBackoffScanTicker = h.scanTicker.factory()
	td.d.withBackoffScanBound = h.bounds.withBound
	td.d.scanBackoff = h.scans.scan
	return h
}

func newSchedHarness(t *testing.T, pools *db.Pools, respond func(ctx context.Context, call int) (int64, error)) *schedHarness {
	t.Helper()
	return enableScheduler(newTestDaemon(t, pools), respond)
}

// fireAndAwait fires one tick, which must not find one pending, and waits for its scan to finish.
func (h *schedHarness) fireAndAwait(t *testing.T) {
	t.Helper()
	h.scans.fired.Add(1)
	h.scanTicker.fire()
	h.scans.finished.waitAtLeast(t, h.scans.fired.Load())
}

// fireAndAwaitStart fires one tick and waits for its scan to start.
func (h *schedHarness) fireAndAwaitStart(t *testing.T) {
	t.Helper()
	h.scans.fired.Add(1)
	h.scanTicker.fire()
	h.scans.started.waitAtLeast(t, h.scans.fired.Load())
}

// requireScansFollowTicks fails if scan i started before tick i+1 was fired: no startup scan and
// no retry within a tick.
func (h *schedHarness) requireScansFollowTicks(t *testing.T) {
	t.Helper()
	h.scans.mu.Lock()
	defer h.scans.mu.Unlock()
	for i, c := range h.scans.calls {
		if c.firedBefore < int64(i+1) {
			t.Errorf("scan %d started after %d fired ticks, want at least %d", i+1, c.firedBefore, i+1)
		}
	}
}

// backoffEntries returns the recorded entries whose message starts "worker backoff".
func backoffEntries(logs *logStore) []recordedEntry {
	var out []recordedEntry
	for _, e := range logs.snapshot() {
		if strings.HasPrefix(e.msg, "worker backoff") {
			out = append(out, e)
		}
	}
	return out
}

func requireRunReturned(t *testing.T, h *schedHarness, err, want error) {
	t.Helper()
	if !errors.Is(err, want) || (want == nil && err != nil) {
		t.Fatalf("Run() = %v, want %v", err, want)
	}
	if !h.scanTicker.stopped.Load() {
		t.Error("scan ticker not stopped after Run returned")
	}
	if n := h.d.liveGoroutines.Load(); n != 0 {
		t.Errorf("liveGoroutines = %d after Run returned, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// TC-118
// ---------------------------------------------------------------------------

func TestDaemonNew_BackoffSchedulerDefaults(t *testing.T) {
	d := New()
	if d.newBackoffScanTicker == nil || d.scanBackoff == nil || d.withBackoffScanBound == nil {
		t.Fatal("BackoffScheduler seams are nil in New()")
	}
	if reflect.ValueOf(d.newBackoffScanTicker).Pointer() != reflect.ValueOf(newStdTicker).Pointer() {
		t.Error("newBackoffScanTicker is not newStdTicker")
	}
	if reflect.ValueOf(d.withBackoffScanBound).Pointer() != reflect.ValueOf(context.WithTimeout).Pointer() {
		t.Error("withBackoffScanBound is not context.WithTimeout")
	}
	if backoffScanInterval != time.Second || backoffScanBound != 5*time.Second {
		t.Errorf("interval, bound = %s, %s, want 1s, 5s", backoffScanInterval, backoffScanBound)
	}
}

func TestDaemonNew_BackoffSchedulerDisabledStartsNothing(t *testing.T) {
	pools, mainConn, _ := testPools(t)
	td := newTestDaemon(t, pools) // newUninitTestDaemon disables the scheduler
	if td.d.newBackoffScanTicker != nil {
		t.Fatal("test Daemon helper left the scheduler enabled")
	}
	td.d.scanBackoff = func(context.Context) (int64, error) {
		t.Error("scan ran with the scheduler disabled")
		return 0, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	b, result := startBusyRun(ctx, t, td)
	if n := b.live.Load(); n != 1 {
		t.Errorf("liveGoroutines while the handler ran = %d, want 1 (no scheduler goroutine)", n)
	}
	cancel()
	<-td.drain.created
	close(b.release)
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v", err)
	}
	if n := td.d.liveGoroutines.Load(); n != 0 {
		t.Errorf("liveGoroutines = %d after Run returned, want 0", n)
	}
	if n := mainConn.connects.Load(); n != 0 {
		t.Errorf("Main pool dialled %d times, want 0", n)
	}
}

func TestBackoffScheduler_ScanPerTick(t *testing.T) {
	pools, _, _ := testPools(t)
	h := newSchedHarness(t, pools, nil)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	<-h.scanTicker.created
	if h.scanTicker.interval != backoffScanInterval {
		t.Errorf("scan ticker interval = %s, want %s", h.scanTicker.interval, backoffScanInterval)
	}
	const ticks = 5
	for range ticks {
		h.fireAndAwait(t)
	}
	cancel()
	requireRunReturned(t, h, <-result, nil)
	if n := h.scans.started.Load(); n != ticks {
		t.Errorf("scans = %d for %d ticks, want %d", n, ticks, ticks)
	}
	if n := h.scanTicker.calls.Load(); n != 1 {
		t.Errorf("scan ticker created %d times, want 1", n)
	}
	h.requireScansFollowTicks(t)
	for i := range ticks {
		h.bounds.mu.Lock()
		bound := h.bounds.contexts[i]
		h.bounds.mu.Unlock()
		if h.scans.call(i).ctxDone != bound.done {
			t.Errorf("scan %d did not run under its bound's context", i+1)
		}
	}
}

func TestBackoffScheduler_IndependentOfClaimAttempt(t *testing.T) {
	pools, _, _ := testPools(t)
	const blockedScan = 4
	releaseScan := make(chan struct{})
	h := newSchedHarness(t, pools, func(_ context.Context, call int) (int64, error) {
		if call == blockedScan {
			<-releaseScan
		}
		return 0, nil
	})
	wakes, wakesDone := newSignalCounter(), newSignalCounter()
	entered, release := make(chan struct{}), make(chan struct{})
	h.d.onWake = func(ctx context.Context) {
		first := wakes.Load() == 0
		wakes.Add(1)
		if first {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		wakesDone.Add(1)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	waitLoopRunning(t, h.testDaemon)
	h.wake <- struct{}{}
	<-entered

	// A wake and a sweep tick wait while the claim attempt is blocked; scans must neither wait
	// for the attempt nor read those sources.
	h.wake <- struct{}{}
	h.ticker.fire()
	for range 3 {
		h.fireAndAwait(t)
	}
	if len(h.wake) != 1 || len(h.ticker.ch) != 1 {
		t.Errorf("pending wake, sweep = %d, %d after scans, want 1, 1 (scheduler read them)", len(h.wake), len(h.ticker.ch))
	}

	// The other direction: with a scan blocked, the first attempt returns and the queued wake's
	// claim attempt starts and completes while the scan is still blocked.
	h.fireAndAwaitStart(t)
	close(release)
	wakesDone.waitAtLeast(t, 2)
	if n := h.scans.finished.Load(); n != blockedScan-1 {
		t.Errorf("scans finished = %d while scan %d is blocked, want %d", n, blockedScan, blockedScan-1)
	}
	if n := h.scans.inFlight.Load(); n != 1 {
		t.Errorf("scans in flight = %d while the queued claim attempt ran, want 1 (still blocked)", n)
	}
	close(releaseScan)
	h.scans.finished.waitAtLeast(t, blockedScan)
	cancel()
	requireRunReturned(t, h, <-result, nil)
	h.requireScansFollowTicks(t)
}

func TestBackoffScheduler_ScansNeverOverlap(t *testing.T) {
	pools, _, _ := testPools(t)
	unblock := make(chan struct{})
	h := newSchedHarness(t, pools, func(_ context.Context, call int) (int64, error) {
		if call == 1 {
			<-unblock
		}
		return 0, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	<-h.scanTicker.created
	h.fireAndAwaitStart(t)
	pending := 0
	for range 3 {
		if h.scanTicker.tryFire() {
			pending++
		}
	}
	if pending != 1 {
		t.Fatalf("%d ticks queued behind a running scan, want 1 (the ticker buffers one)", pending)
	}
	if n := h.scans.started.Load(); n != 1 {
		t.Errorf("scans started while one was running = %d, want 1", n)
	}
	h.scans.fired.Add(1)
	close(unblock)
	h.scans.finished.waitAtLeast(t, 2)
	cancel()
	requireRunReturned(t, h, <-result, nil)
	if n := h.scans.started.Load(); n != 2 {
		t.Errorf("scans = %d, want 2 (one further scan for the queued tick)", n)
	}
	if n := h.scans.maxInFlight.Load(); n != 1 {
		t.Errorf("max concurrent scans = %d, want 1", n)
	}
}

func TestBackoffScheduler_FailureDoesNotEndRun(t *testing.T) {
	pools, _, _ := testPools(t)
	h := newSchedHarness(t, pools, func(context.Context, int) (int64, error) { return 0, errScanTest })
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	<-h.scanTicker.created
	for range 3 {
		h.fireAndAwait(t)
		h.wake <- struct{}{}
		if got := <-h.rec.dispatched; got != "wake" {
			t.Fatalf("dispatched %q, want wake", got)
		}
	}
	select {
	case err := <-result:
		t.Fatalf("Run returned %v after failed scans", err)
	default:
	}
	cancel()
	requireRunReturned(t, h, <-result, nil)
	if n := h.scans.started.Load(); n != 3 {
		t.Errorf("scans = %d for 3 ticks, want 3 (no retry within a tick)", n)
	}
	h.requireScansFollowTicks(t)
}

func TestBackoffScheduler_ScanBound(t *testing.T) {
	pools, _, _ := testPools(t)
	type outcome struct {
		name    string
		respond func(ctx context.Context, call int) (int64, error)
		expire  bool
		logMsg  string
	}
	for _, oc := range []outcome{
		{name: "success", respond: func(context.Context, int) (int64, error) { return 1, nil }, logMsg: "worker backoff scan"},
		{name: "failure", respond: func(context.Context, int) (int64, error) { return 0, errScanTest }, logMsg: "worker backoff scan failed"},
		{name: "timeout", respond: func(ctx context.Context, _ int) (int64, error) { return blockOnContext(ctx) }, expire: true, logMsg: "worker backoff scan failed"},
		{name: "stop", respond: func(ctx context.Context, _ int) (int64, error) { return blockOnContext(ctx) }},
	} {
		t.Run(oc.name, func(t *testing.T) {
			h := newSchedHarness(t, pools, oc.respond)
			var releasedAtLog atomic.Bool
			if oc.logMsg != "" {
				h.logs.onMessage(oc.logMsg, func() { releasedAtLog.Store(h.bounds.allReleased()) })
			}
			ctx, cancel := context.WithCancel(t.Context())
			result := startRun(ctx, t, h.testDaemon)
			<-h.scanTicker.created
			h.fireAndAwaitStart(t)
			if oc.expire {
				h.bounds.expire(0)
			}
			if oc.logMsg != "" {
				h.logs.waitForMessage(t, oc.logMsg)
				if !releasedAtLog.Load() {
					t.Error("bound not released before the scan was logged")
				}
			}
			cancel()
			requireRunReturned(t, h, <-result, nil)
			if n := h.bounds.count(); n != 1 {
				t.Fatalf("bounds created = %d, want 1", n)
			}
			if d := h.bounds.duration(0); d != backoffScanBound {
				t.Errorf("bound = %s, want %s", d, backoffScanBound)
			}
			if !h.bounds.allReleased() {
				t.Error("bound not released")
			}
			if oc.expire {
				if err := h.scans.result(0); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("timed-out scan returned %v, want context.DeadlineExceeded", err)
				}
				requireEntries(t, backoffEntries(h.logs), []wantEntry{scanFailedWarn(h.d, h.scans.result(0))})
			}
			if oc.name == "stop" {
				if got := backoffEntries(h.logs); len(got) != 0 {
					t.Errorf("stopped scan logged %v, want nothing", describeEntries(got))
				}
			}
		})
	}
}

func TestBackoffScheduler_ProductionScanUsesMainPool(t *testing.T) {
	pools, mainConn, heartbeatConn := newScanFakePools(t)
	td := newTestDaemon(t, pools)
	ft := newSchedTicker()
	td.d.newBackoffScanTicker = ft.factory()
	td.d.scanBackoff = td.d.scanBackoffOnMainPool
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	<-ft.created
	ft.fire()
	mainConn.changed.waitUntil(t, func() bool { return len(mainConn.recorded()) >= 1 })
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v", err)
	}
	stmts := mainConn.recorded()
	if len(stmts) != 1 || stmts[0].query != backoffResumptionStatement {
		t.Errorf("Main pool statements = %v, want one backoffResumptionStatement", stmts)
	}
	if n := heartbeatConn.connections(); n != 0 {
		t.Errorf("Heartbeat pool connections = %d, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// TC-119
// ---------------------------------------------------------------------------

func TestBackoffScheduler_StartsAfterLoopStart(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newUninitTestDaemon(t)
	ft := newSchedTicker()
	var calls atomic.Int32
	var loggedFirst atomic.Bool
	td.d.newBackoffScanTicker = func(d time.Duration) timerSource {
		calls.Add(1)
		loggedFirst.Store(td.logs.countMessage("worker loop started") == 1)
		return ft.factory()(d)
	}
	td.d.scanBackoff = func(context.Context) (int64, error) { return 0, nil }
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("scan ticker created %d times by New and Init, want 0", n)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	<-ft.created
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v", err)
	}
	if n := calls.Load(); n != 1 || !loggedFirst.Load() {
		t.Errorf("scan ticker created %d times, after loop start = %v; want once, after", n, loggedFirst.Load())
	}
}

func TestBackoffScheduler_StopAlreadyRaisedStartsNothing(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, td *testDaemon) error
	}{
		{"Shutdown before Run", func(t *testing.T, td *testDaemon) error {
			t.Helper()
			if err := td.d.Shutdown(t.Context()); err != nil {
				t.Fatalf("Shutdown() = %v", err)
			}
			if err := td.d.Run(t.Context()); !errors.Is(err, ErrStopped) {
				t.Fatalf("Run() = %v, want ErrStopped", err)
			}
			return nil
		}},
		{"root already cancelled", func(_ *testing.T, td *testDaemon) error { return td.d.Run(cancelledContext()) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pools, mainConn, heartbeatConn := testPools(t)
			td := newTestDaemon(t, pools)
			var calls atomic.Int32
			td.d.newBackoffScanTicker = func(time.Duration) timerSource {
				calls.Add(1)
				return newFakeTicker()
			}
			td.d.scanBackoff = func(context.Context) (int64, error) {
				t.Error("scan ran with the stop already raised")
				return 0, nil
			}
			if err := tc.run(t, td); err != nil {
				t.Fatalf("Run() = %v", err)
			}
			if n := calls.Load(); n != 0 {
				t.Errorf("scan ticker created %d times, want 0", n)
			}
			if n := mainConn.connects.Load() + heartbeatConn.connects.Load(); n != 0 {
				t.Errorf("Datastore dialled %d times, want 0", n)
			}
			if n := td.d.liveGoroutines.Load(); n != 0 {
				t.Errorf("liveGoroutines = %d, want 0", n)
			}
		})
	}
}

// raiseStop raises the stop by root cancellation or Shutdown and returns once it is observable,
// with a channel that yields Shutdown's result (nil for root cancellation).
func raiseStop(t *testing.T, td *testDaemon, cancel context.CancelFunc, viaShutdown bool) <-chan error {
	t.Helper()
	shutdown := make(chan error, 1)
	if !viaShutdown {
		cancel()
		shutdown <- nil
		return shutdown
	}
	go func() { shutdown <- td.d.Shutdown(context.Background()) }()
	<-td.d.stopRequested
	return shutdown
}

func TestBackoffScheduler_StopPrecedenceTrials(t *testing.T) {
	const trials = 1000
	for _, viaShutdown := range []bool{false, true} {
		for _, busy := range []bool{false, true} {
			for _, sched := range []schedulerAtStop{schedulerIdleAtSelect, schedulerTickPending, schedulerScanRunning} {
				name := fmt.Sprintf("%s/%s/%s",
					map[bool]string{false: "root cancel", true: "Shutdown"}[viaShutdown],
					map[bool]string{false: "idle", true: "busy"}[busy],
					sched)
				t.Run(name, func(t *testing.T) {
					pools, _, _ := testPools(t)
					for trial := range trials {
						stopPrecedenceTrial(t, pools, trial, viaShutdown, busy, sched)
						if t.Failed() {
							return
						}
					}
				})
			}
		}
	}
}

// schedulerAtStop is what the scheduler is doing when a stop-precedence trial raises the stop.
type schedulerAtStop string

const (
	// schedulerIdleAtSelect: no scan has run; a tick arrives only after the stop (as the idle
	// trials in daemon_test.go do for wakes and sweeps).
	schedulerIdleAtSelect schedulerAtStop = "idle at select"
	// schedulerTickPending: a scan blocked on a release the test closes after the stop, with a
	// second tick queued behind it.
	schedulerTickPending schedulerAtStop = "tick pending"
	// schedulerScanRunning: a scan blocked on its context, with a second tick queued behind it.
	schedulerScanRunning schedulerAtStop = "scan running"
)

// stopPrecedenceTrial runs one trial. Idle at select, no scan may start at all; otherwise the
// first scan is the one in progress when the stop is raised, and no second scan may start.
func stopPrecedenceTrial(t *testing.T, pools *db.Pools, trial int, viaShutdown, busy bool, sched schedulerAtStop) {
	t.Helper()
	releaseScan := make(chan struct{})
	h := newSchedHarness(t, pools, func(ctx context.Context, call int) (int64, error) {
		if call > 1 {
			return 0, nil
		}
		if sched == schedulerScanRunning {
			return blockOnContext(ctx)
		}
		<-releaseScan
		return 0, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Idle at select: once the main loop is ready (busy: the claim attempt is running), the
	// scheduler raises the stop and queues a tick from inside C(), so both are ready when its select
	// polls and either case may win.
	var shutdown <-chan error
	loopReady, hooked := make(chan struct{}), make(chan struct{})
	if sched == schedulerIdleAtSelect {
		h.scanTicker.onC = func() {
			<-loopReady
			shutdown = raiseStop(t, h.testDaemon, cancel, viaShutdown)
			h.scanTicker.tryFire()
			close(hooked)
		}
	}
	var b *blockingHandler
	var result <-chan error
	if busy {
		b, result = startBusyRun(ctx, t, h.testDaemon)
	} else {
		result = startRun(ctx, t, h.testDaemon)
	}
	close(loopReady)
	<-h.scanTicker.created
	wantScans := int64(1)
	if sched == schedulerIdleAtSelect {
		wantScans = 0
		<-hooked // shutdown is set before hooked closes
	} else {
		h.fireAndAwaitStart(t)
		if !h.scanTicker.tryFire() {
			t.Fatalf("trial %d: no tick could be queued behind the running scan", trial)
		}
		shutdown = raiseStop(t, h.testDaemon, cancel, viaShutdown)
	}

	switch sched {
	case schedulerIdleAtSelect:
	case schedulerScanRunning:
		<-h.scans.call(0).ctxDone
	case schedulerTickPending:
		close(releaseScan)
	}
	if busy {
		close(b.release)
	}
	err := <-result
	if serr := <-shutdown; serr != nil {
		t.Fatalf("trial %d: Shutdown() = %v", trial, serr)
	}
	if err != nil {
		t.Fatalf("trial %d: Run() = %v", trial, err)
	}
	if n := h.scans.started.Load(); n != wantScans {
		t.Fatalf("trial %d: %d scans started, want %d (none after the stop)", trial, n, wantScans)
	}
	if !h.scanTicker.stopped.Load() {
		t.Fatalf("trial %d: scan ticker not stopped", trial)
	}
	if n := h.d.liveGoroutines.Load(); n != 0 {
		t.Fatalf("trial %d: liveGoroutines = %d after Run returned, want 0", trial, n)
	}
}

func TestBackoffScheduler_ShutdownCancelsScanBeforeDrain(t *testing.T) {
	pools, _, _ := testPools(t)
	scanCancelled, releaseScan := make(chan struct{}), make(chan struct{})
	var h *schedHarness
	h = newSchedHarness(t, pools, func(ctx context.Context, _ int) (int64, error) {
		<-ctx.Done()
		close(scanCancelled)
		<-h.drain.created // the scan's context is cancelled before the drain timer exists
		<-releaseScan     // then hold its return until the test releases it
		return 0, fmt.Errorf("test scan: %w", ctx.Err())
	})
	b, result := startBusyRun(t.Context(), t, h.testDaemon)
	<-h.scanTicker.created
	h.fireAndAwaitStart(t)

	shutdown := raiseStop(t, h.testDaemon, nil, true)
	<-scanCancelled
	<-h.drain.created

	// The claim attempt finishes inside the drain bound while the scan is still held: Run must
	// keep waiting for the scheduler after the drain.
	close(b.release)
	<-b.exited
	select {
	case err := <-result:
		t.Fatalf("Run returned %v while the scheduler was still running", err)
	default:
	}
	if n := h.scans.finished.Load(); n != 0 {
		t.Fatalf("scans finished = %d while the scan is held, want 0", n)
	}

	close(releaseScan)
	requireRunReturned(t, h, <-result, nil)
	if err := <-shutdown; err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	if n := h.scans.finished.Load(); n != 1 {
		t.Errorf("scans finished = %d when Run returned, want 1", n)
	}
}

func TestBackoffScheduler_ExitedOnEveryStopPath(t *testing.T) {
	pools, _, _ := testPools(t)
	requireLastStopped := func(t *testing.T, h *schedHarness) {
		t.Helper()
		entries := h.logs.snapshot()
		if last := entries[len(entries)-1]; last.msg != "worker loop stopped" {
			t.Errorf("last entry %q, want \"worker loop stopped\"", last.msg)
		}
	}
	t.Run("idle stop", func(t *testing.T) {
		h := newSchedHarness(t, pools, nil)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, h.testDaemon)
		<-h.scanTicker.created
		h.fireAndAwait(t)
		cancel()
		requireRunReturned(t, h, <-result, nil)
		requireLastStopped(t, h)
	})
	t.Run("drain within bound", func(t *testing.T) {
		h := newSchedHarness(t, pools, nil)
		ctx, cancel := context.WithCancel(t.Context())
		b, result := startBusyRun(ctx, t, h.testDaemon)
		<-h.scanTicker.created
		h.fireAndAwait(t)
		cancel()
		<-h.drain.created
		close(b.release)
		requireRunReturned(t, h, <-result, nil)
		requireLastStopped(t, h)
	})
	t.Run("drain bound exceeded", func(t *testing.T) {
		h := newSchedHarness(t, pools, nil)
		ctx, cancel := context.WithCancel(t.Context())
		_, result := startBusyRun(ctx, t, h.testDaemon)
		<-h.scanTicker.created
		h.fireAndAwait(t)
		cancel()
		<-h.drain.created
		h.drain.fire()
		requireRunReturned(t, h, <-result, ErrShutdownDeadlineExceeded)
		requireLastStopped(t, h)
	})
}

func TestBackoffScheduler_ClosedTickSource(t *testing.T) {
	pools, _, _ := testPools(t)
	const closedMsg = "worker backoff scheduler tick source closed"
	t.Run("no stop raised", func(t *testing.T) {
		h := newSchedHarness(t, pools, nil)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, h.testDaemon)
		<-h.scanTicker.created
		h.scanTicker.closeSource()
		<-h.scanTicker.stoppedCh
		h.wake <- struct{}{}
		if got := <-h.rec.dispatched; got != "wake" {
			t.Fatalf("dispatched %q after the tick source closed, want wake", got)
		}
		cancel()
		requireRunReturned(t, h, <-result, nil)
		if n := h.scans.started.Load(); n != 0 {
			t.Errorf("scans = %d after the tick source closed, want 0", n)
		}
		requireEntries(t, backoffEntries(h.logs), []wantEntry{{level: slog.LevelWarn, msg: closedMsg}})
	})
	t.Run("after stop observed", func(t *testing.T) {
		release := make(chan struct{})
		h := newSchedHarness(t, pools, func(context.Context, int) (int64, error) {
			<-release
			return 0, nil
		})
		result := startRun(t.Context(), t, h.testDaemon)
		<-h.scanTicker.created
		h.fireAndAwaitStart(t)
		shutdown := raiseStop(t, h.testDaemon, nil, true)
		h.scanTicker.closeSource()
		close(release)
		requireRunReturned(t, h, <-result, nil)
		if err := <-shutdown; err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
		if n := h.scans.started.Load(); n != 1 {
			t.Errorf("scans = %d, want 1", n)
		}
		if got := backoffEntries(h.logs); len(got) != 0 {
			t.Errorf("entries %v, want none (CLOSED_TICK_AFTER_STOP_SILENT)", describeEntries(got))
		}
	})
	t.Run("after stop observed, idle at select", func(t *testing.T) {
		const trials = 1000
		for _, viaShutdown := range []bool{false, true} {
			for trial := range trials {
				h := newSchedHarness(t, pools, func(context.Context, int) (int64, error) {
					t.Errorf("trial %d: scan ran after the stop", trial)
					return 0, nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				// From inside C(): raise the stop and close the source, so both are ready when the
				// select polls and the closed-source stop check may run.
				var shutdown <-chan error
				hooked := make(chan struct{})
				h.scanTicker.onC = func() {
					shutdown = raiseStop(t, h.testDaemon, cancel, viaShutdown)
					h.scanTicker.closeSource()
					close(hooked)
				}
				result := startRun(ctx, t, h.testDaemon)
				<-hooked // shutdown is set before hooked closes
				requireRunReturned(t, h, <-result, nil)
				cancel()
				if err := <-shutdown; err != nil {
					t.Fatalf("trial %d: Shutdown() = %v", trial, err)
				}
				if got := backoffEntries(h.logs); len(got) != 0 {
					t.Fatalf("trial %d (shutdown %v): entries %v, want none (CLOSED_TICK_AFTER_STOP_SILENT)",
						trial, viaShutdown, describeEntries(got))
				}
				if t.Failed() {
					return
				}
			}
		}
	})
}

// ---------------------------------------------------------------------------
// TC-120 (part 2)
// ---------------------------------------------------------------------------

func TestBackoffScheduler_LogSequence(t *testing.T) {
	pools, _, _ := testPools(t)
	type step struct {
		notified int64
		fail     bool
		timeout  bool
	}
	script := []step{
		{notified: 0},
		{notified: 1},
		{notified: 3},
		{fail: true},
		{timeout: true},
		{fail: true},
		{fail: true},
		{fail: true},
		{notified: 0},
		{fail: true},
		{notified: 2},
		{fail: true},
	}
	h := newSchedHarness(t, pools, func(ctx context.Context, call int) (int64, error) {
		if call > len(script) {
			return blockOnContext(ctx) // ended by Shutdown
		}
		s := script[call-1]
		switch {
		case s.timeout:
			<-ctx.Done()
			return 0, fmt.Errorf("worker: backoff scan: statement: %w", ctx.Err())
		case s.fail:
			return 0, fmt.Errorf("worker: backoff scan: statement: scan %d: %w", call, errScanTest)
		default:
			return s.notified, nil
		}
	})
	result := startRun(t.Context(), t, h.testDaemon)
	<-h.scanTicker.created
	for i, s := range script {
		if s.timeout {
			h.fireAndAwaitStart(t)
			h.bounds.expire(i)
			h.scans.finished.waitAtLeast(t, int64(i+1))
			continue
		}
		h.fireAndAwait(t)
	}
	h.fireAndAwaitStart(t)
	shutdown := raiseStop(t, h.testDaemon, nil, true)
	requireRunReturned(t, h, <-result, nil)
	if err := <-shutdown; err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}

	if err := h.scans.result(4); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed-out scan returned %v, want context.DeadlineExceeded", err)
	}
	e := func(i int) error { return h.scans.result(i) }
	d := h.d
	requireEntries(t, backoffEntries(h.logs), []wantEntry{
		scanNotified(1),
		scanNotified(3),
		scanFailedWarn(d, e(3)),
		scanFailedDebug(d, e(4), 2),
		scanFailedDebug(d, e(5), 3),
		scanFailedDebug(d, e(6), 4),
		scanFailedDebug(d, e(7), 5),
		scanRecovered(5),
		scanFailedWarn(d, e(9)),
		scanRecovered(1),
		scanNotified(2),
		scanFailedWarn(d, e(11)),
	})
}

func TestBackoffScheduler_LogsNeverRevealSecrets(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newUninitTestDaemon(t)
	cfg := validConfig()
	cfg.DatabaseURL = sentinelURL
	if err := td.d.Init(cfg, pools, td.logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	h := enableScheduler(td, func(_ context.Context, call int) (int64, error) {
		if call <= 2 {
			return 0, fmt.Errorf("worker: backoff scan: statement: connect %s: password %s rejected: %w", sentinelURL, sentinelPassword, errScanTest)
		}
		return 1, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	<-h.scanTicker.created
	for range 3 {
		h.fireAndAwait(t)
	}
	h.scanTicker.closeSource()
	h.logs.waitForMessage(t, "worker backoff scheduler tick source closed")
	cancel()
	requireRunReturned(t, h, <-result, nil)

	if n := len(backoffEntries(h.logs)); n != 5 {
		t.Errorf("scheduler entries = %d, want 5 (warn, debug, recovered, notified, closed)", n)
	}
	for _, entry := range h.logs.snapshot() {
		texts := make([]string, 0, 1+len(entry.ordered))
		texts = append(texts, entry.msg)
		for _, a := range entry.ordered {
			texts = append(texts, a.Value.String())
		}
		for _, text := range texts {
			for _, secret := range []string{sentinelURL, sentinelPassword} {
				if strings.Contains(text, secret) {
					t.Errorf("entry %q reveals %q in %q", entry.msg, secret, text)
				}
			}
		}
	}
}
