package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// Active Reaper wiring harness (020 research R-08, R-10). The reaper runs in a test Daemon on a
// fake tick source (schedTicker), a recording step seam (scanRecorder, whose seam shape the reap
// step shares) and fakeRenewalBounds as its per-step bound. No sleeps: every wait is on a channel,
// a signalCounter or the log store.
// TC-124: cadence, interval, independence, overlap, bound, failure, Main pool, defaults, off switch.
// TC-125: draining within one pass.
// TC-126: start, stop precedence, shutdown before drain, every stop path, closed tick source.
// TC-127 (part 2): the FR-013 sequence, redaction and the mid-drain Shutdown.
// ---------------------------------------------------------------------------

// reapHarness is a test Daemon with the Active Reaper re-enabled on fakes.
type reapHarness struct {
	*testDaemon
	reapTicker *schedTicker
	bounds     *fakeRenewalBounds
	steps      *scanRecorder
}

// enableReaper re-enables the reaper that newUninitTestDaemon disabled, on fakes. respond answers
// step n (1-based); nil answers (0, nil).
func enableReaper(td *testDaemon, respond func(ctx context.Context, call int) (int64, error)) *reapHarness {
	h := &reapHarness{testDaemon: td, reapTicker: newSchedTicker(), bounds: newFakeRenewalBounds(), steps: newScanRecorder(respond)}
	td.d.newReaperTicker = h.reapTicker.factory()
	td.d.withReapStepBound = h.bounds.withBound
	td.d.reapExpired = h.steps.scan
	return h
}

func newReapHarness(t *testing.T, pools *db.Pools, respond func(ctx context.Context, call int) (int64, error)) *reapHarness {
	t.Helper()
	return enableReaper(newTestDaemon(t, pools), respond)
}

// fireAndAwaitSteps fires one tick, which must not find one pending, and waits until steps more
// steps have finished in total.
func (h *reapHarness) fireAndAwaitSteps(t *testing.T, steps int64) {
	t.Helper()
	want := h.steps.finished.Load() + steps
	h.steps.fired.Add(1)
	h.reapTicker.fire()
	h.steps.finished.waitAtLeast(t, want)
}

// fireAndAwait fires one tick and waits for its single-step pass's step to finish.
func (h *reapHarness) fireAndAwait(t *testing.T) {
	t.Helper()
	h.fireAndAwaitSteps(t, 1)
}

// fireAndAwaitStart fires one tick and waits for the next step to start.
func (h *reapHarness) fireAndAwaitStart(t *testing.T) {
	t.Helper()
	want := h.steps.started.Load() + 1
	h.steps.fired.Add(1)
	h.reapTicker.fire()
	h.steps.started.waitAtLeast(t, want)
}

// requirePassesFollowTicks fails if step i of single-step passes started before tick i+1 was
// fired: no startup pass and no retry within a tick.
func (h *reapHarness) requirePassesFollowTicks(t *testing.T) {
	t.Helper()
	h.steps.mu.Lock()
	defer h.steps.mu.Unlock()
	for i, c := range h.steps.calls {
		if c.firedBefore < int64(i+1) {
			t.Errorf("step %d started after %d fired ticks, want at least %d", i+1, c.firedBefore, i+1)
		}
	}
}

// boundsReleasedBefore reports whether the first n step bounds have all been released.
func boundsReleasedBefore(b *fakeRenewalBounds, n int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := 0; i < n && i < len(b.released); i++ {
		if !b.released[i].Load() {
			return false
		}
	}
	return true
}

// reaperEntries returns the recorded entries the reaper writes.
func reaperEntries(logs *logStore) []recordedEntry {
	var out []recordedEntry
	for _, e := range logs.snapshot() {
		if strings.HasPrefix(e.msg, "worker reap pass") || strings.HasPrefix(e.msg, "worker active reaper") {
			out = append(out, e)
		}
	}
	return out
}

func requireReaperRunReturned(t *testing.T, h *reapHarness, err, want error) {
	t.Helper()
	if !errors.Is(err, want) || (want == nil && err != nil) {
		t.Fatalf("Run() = %v, want %v", err, want)
	}
	if !h.reapTicker.stopped.Load() {
		t.Error("reaper ticker not stopped after Run returned")
	}
	if n := h.d.liveGoroutines.Load(); n != 0 {
		t.Errorf("liveGoroutines = %d after Run returned, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// TC-125: draining within one pass (runReapPass called directly on an Initialized Daemon).
// ---------------------------------------------------------------------------

// passHarness drives runReapPass directly. It records, for every step, whether all earlier bounds
// had been released when the step started.
func newPassHarness(t *testing.T, respond func(ctx context.Context, call int) (int64, error)) (*reapHarness, *atomic.Bool) {
	t.Helper()
	pools, _, _ := testPools(t)
	var h *reapHarness
	var unreleased atomic.Bool
	h = newReapHarness(t, pools, func(ctx context.Context, call int) (int64, error) {
		if !boundsReleasedBefore(h.bounds, call-1) {
			unreleased.Store(true)
		}
		return respond(ctx, call)
	})
	return h, &unreleased
}

func requirePassBounds(t *testing.T, h *reapHarness, unreleased *atomic.Bool, steps int) {
	t.Helper()
	if n := h.bounds.count(); n != steps {
		t.Fatalf("bounds created = %d, want %d (one per step)", n, steps)
	}
	for i := range steps {
		if d := h.bounds.duration(i); d != reapStepBound {
			t.Errorf("bound %d = %s, want %s", i, d, reapStepBound)
		}
	}
	if unreleased.Load() {
		t.Error("a step started before the previous step's bound was released")
	}
	if !h.bounds.allReleased() {
		t.Error("a bound was not released before runReapPass returned")
	}
}

func TestReapPass_DrainsFullBatches(t *testing.T) {
	counts := []int64{reapStepLimit, reapStepLimit, 17}
	h, unreleased := newPassHarness(t, func(_ context.Context, call int) (int64, error) { return counts[call-1], nil })
	reaped, err := h.d.runReapPass(t.Context())
	if err != nil || reaped != 2017 {
		t.Fatalf("runReapPass = (%d, %v), want (2017, nil)", reaped, err)
	}
	if n := h.steps.started.Load(); n != 3 {
		t.Errorf("steps = %d, want 3", n)
	}
	requirePassBounds(t, h, unreleased, 3)
}

func TestReapPass_ShortStepEndsPass(t *testing.T) {
	h, unreleased := newPassHarness(t, func(context.Context, int) (int64, error) { return reapStepLimit - 1, nil })
	reaped, err := h.d.runReapPass(t.Context())
	if err != nil || reaped != reapStepLimit-1 {
		t.Fatalf("runReapPass = (%d, %v), want (999, nil)", reaped, err)
	}
	if n := h.steps.started.Load(); n != 1 {
		t.Errorf("steps = %d, want 1", n)
	}
	requirePassBounds(t, h, unreleased, 1)
}

func TestReapPass_FailureEndsPass(t *testing.T) {
	h, unreleased := newPassHarness(t, func(_ context.Context, call int) (int64, error) {
		if call == 1 {
			return reapStepLimit, nil
		}
		return reapStepLimit, errReapTest // a failed step's count is ignored (plan D-7)
	})
	reaped, err := h.d.runReapPass(t.Context())
	if !errors.Is(err, errReapTest) || reaped != reapStepLimit {
		t.Fatalf("runReapPass = (%d, %v), want (1000, errReapTest)", reaped, err)
	}
	if n := h.steps.started.Load(); n != 2 {
		t.Errorf("steps = %d, want 2", n)
	}
	requirePassBounds(t, h, unreleased, 2)
}

func TestReapPass_StopAfterFullStep(t *testing.T) {
	t.Run("Shutdown requested", func(t *testing.T) {
		var h *reapHarness
		h, unreleased := newPassHarness(t, func(context.Context, int) (int64, error) {
			requestStopNotRunning(h.testDaemon)
			return reapStepLimit, nil
		})
		reaped, err := h.d.runReapPass(t.Context())
		if err != nil || reaped != reapStepLimit {
			t.Fatalf("runReapPass = (%d, %v), want (1000, nil)", reaped, err)
		}
		if n := h.steps.started.Load(); n != 1 {
			t.Errorf("steps = %d, want 1 (no step after the stop)", n)
		}
		requirePassBounds(t, h, unreleased, 1)
	})
	t.Run("pass context cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		h, unreleased := newPassHarness(t, func(context.Context, int) (int64, error) {
			cancel()
			return reapStepLimit, nil
		})
		reaped, err := h.d.runReapPass(ctx)
		if err != nil || reaped != reapStepLimit {
			t.Fatalf("runReapPass = (%d, %v), want (1000, nil)", reaped, err)
		}
		if n := h.steps.started.Load(); n != 1 {
			t.Errorf("steps = %d, want 1 (no step after the stop)", n)
		}
		requirePassBounds(t, h, unreleased, 1)
	})
}

// ---------------------------------------------------------------------------
// TC-124
// ---------------------------------------------------------------------------

func TestDaemonNew_ActiveReaperDefaults(t *testing.T) {
	d := New()
	if d.newReaperTicker == nil || d.reapExpired == nil || d.withReapStepBound == nil {
		t.Fatal("Active Reaper seams are nil in New()")
	}
	if reflect.ValueOf(d.newReaperTicker).Pointer() != reflect.ValueOf(newStdTicker).Pointer() {
		t.Error("newReaperTicker is not newStdTicker")
	}
	if reflect.ValueOf(d.withReapStepBound).Pointer() != reflect.ValueOf(context.WithTimeout).Pointer() {
		t.Error("withReapStepBound is not context.WithTimeout")
	}
	if reflect.ValueOf(d.reapExpired).Pointer() != reflect.ValueOf(d.reapOnMainPool).Pointer() {
		t.Error("reapExpired is not reapOnMainPool")
	}
	if reapStepBound != 5*time.Second || reapStepLimit != 1000 {
		t.Errorf("bound, limit = %s, %d, want 5s, 1000", reapStepBound, reapStepLimit)
	}
}

func TestActiveReaper_DisabledStartsNothing(t *testing.T) {
	pools, mainConn, _ := testPools(t)
	td := newTestDaemon(t, pools) // newUninitTestDaemon disables the reaper
	if td.d.newReaperTicker != nil {
		t.Fatal("test Daemon helper left the reaper enabled")
	}
	td.d.reapExpired = func(context.Context) (int64, error) {
		t.Error("reap step ran with the reaper disabled")
		return 0, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	b, result := startBusyRun(ctx, t, td)
	if n := b.live.Load(); n != 1 {
		t.Errorf("liveGoroutines while the handler ran = %d, want 1 (no reaper goroutine)", n)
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

func TestActiveReaper_PassPerTick(t *testing.T) {
	pools, _, _ := testPools(t)
	h := newReapHarness(t, pools, nil)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	<-h.reapTicker.created
	if n := h.steps.started.Load(); n != 0 {
		t.Errorf("steps before the first tick = %d, want 0", n)
	}
	const ticks = 5
	for range ticks {
		h.fireAndAwait(t)
	}
	cancel()
	requireReaperRunReturned(t, h, <-result, nil)
	if n := h.steps.started.Load(); n != ticks {
		t.Errorf("passes = %d for %d ticks, want %d", n, ticks, ticks)
	}
	if n := h.reapTicker.calls.Load(); n != 1 {
		t.Errorf("reaper ticker created %d times, want 1", n)
	}
	h.requirePassesFollowTicks(t)
	for i := range ticks {
		h.bounds.mu.Lock()
		bound := h.bounds.contexts[i]
		h.bounds.mu.Unlock()
		if h.steps.call(i).ctxDone != bound.done {
			t.Errorf("step %d did not run under its bound's context", i+1)
		}
	}
}

func TestActiveReaper_IntervalFromConfig(t *testing.T) {
	pools, _, _ := testPools(t)
	for _, tc := range []struct {
		seconds int
		want    time.Duration
	}{
		{1, time.Second},
		{1 << 40, time.Duration(math.MaxInt64)},
		{math.MaxInt, time.Duration(math.MaxInt64)},
	} {
		t.Run(strconv.Itoa(tc.seconds), func(t *testing.T) {
			td := newUninitTestDaemon(t)
			cfg := validConfig()
			cfg.ReaperIntervalSeconds = tc.seconds
			if err := td.d.Init(cfg, pools, td.logger, noopTracer()); err != nil {
				t.Fatalf("Init: %v", err)
			}
			h := enableReaper(td, nil)
			ctx, cancel := context.WithCancel(t.Context())
			result := startRun(ctx, t, h.testDaemon)
			<-h.reapTicker.created
			cancel()
			requireReaperRunReturned(t, h, <-result, nil)
			if h.reapTicker.interval != tc.want {
				t.Errorf("reaper ticker interval = %s, want %s", h.reapTicker.interval, tc.want)
			}
		})
	}
}

func TestActiveReaper_IndependentOfClaimAndScheduler(t *testing.T) {
	pools, _, _ := testPools(t)
	const blockedStep = 4
	releaseStep, releaseScan := make(chan struct{}), make(chan struct{})
	h := newReapHarness(t, pools, func(_ context.Context, call int) (int64, error) {
		if call == blockedStep {
			<-releaseStep
		}
		return 0, nil
	})
	sched := enableScheduler(h.testDaemon, func(_ context.Context, call int) (int64, error) {
		if call == 1 {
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
	<-sched.scanTicker.created
	sched.fireAndAwaitStart(t) // the scheduler's first scan is now blocked too

	// A wake and a sweep tick wait while the claim attempt is blocked; passes must neither wait for
	// the attempt or the blocked scan nor read those sources.
	h.wake <- struct{}{}
	h.ticker.fire()
	<-h.reapTicker.created
	for range blockedStep - 1 {
		h.fireAndAwait(t)
	}
	if len(h.wake) != 1 || len(h.ticker.ch) != 1 {
		t.Errorf("pending wake, sweep = %d, %d after passes, want 1, 1 (reaper read them)", len(h.wake), len(h.ticker.ch))
	}

	// The other direction: with a step blocked, the first attempt returns, the queued wake's claim
	// attempt completes, and the scheduler finishes its scan and runs another, all while the step is
	// still blocked.
	h.fireAndAwaitStart(t)
	close(release)
	wakesDone.waitAtLeast(t, 2)
	close(releaseScan)
	sched.scans.finished.waitAtLeast(t, 1)
	sched.fireAndAwait(t)
	if n := h.steps.finished.Load(); n != blockedStep-1 {
		t.Errorf("steps finished = %d while step %d is blocked, want %d", n, blockedStep, blockedStep-1)
	}
	if n := h.steps.inFlight.Load(); n != 1 {
		t.Errorf("steps in flight = %d while claims and scans ran, want 1 (still blocked)", n)
	}
	close(releaseStep)
	h.steps.finished.waitAtLeast(t, blockedStep)
	cancel()
	requireReaperRunReturned(t, h, <-result, nil)
	h.requirePassesFollowTicks(t)
}

func TestActiveReaper_PassesNeverOverlap(t *testing.T) {
	pools, _, _ := testPools(t)
	unblock := make(chan struct{})
	h := newReapHarness(t, pools, func(_ context.Context, call int) (int64, error) {
		if call == 1 {
			<-unblock
		}
		return 0, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	<-h.reapTicker.created
	h.fireAndAwaitStart(t)
	pending := 0
	for range 3 {
		if h.reapTicker.tryFire() {
			pending++
		}
	}
	if pending != 1 {
		t.Fatalf("%d ticks queued behind a running pass, want 1 (the ticker buffers one)", pending)
	}
	if n := h.steps.started.Load(); n != 1 {
		t.Errorf("steps started while a pass was running = %d, want 1", n)
	}
	h.steps.fired.Add(1)
	close(unblock)
	h.steps.finished.waitAtLeast(t, 2)
	cancel()
	requireReaperRunReturned(t, h, <-result, nil)
	if n := h.steps.started.Load(); n != 2 {
		t.Errorf("passes = %d, want 2 (one further pass for the queued tick)", n)
	}
	if n := h.steps.maxInFlight.Load(); n != 1 {
		t.Errorf("max concurrent steps = %d, want 1", n)
	}
}

func TestActiveReaper_StepBound(t *testing.T) {
	pools, _, _ := testPools(t)
	type outcome struct {
		name    string
		respond func(ctx context.Context, call int) (int64, error)
		expire  bool
		logMsg  string
	}
	for _, oc := range []outcome{
		{name: "success", respond: func(context.Context, int) (int64, error) { return 1, nil }, logMsg: "worker reap pass"},
		{name: "failure", respond: func(context.Context, int) (int64, error) { return 0, errReapTest }, logMsg: "worker reap pass failed"},
		{name: "timeout", respond: func(ctx context.Context, _ int) (int64, error) { return blockOnContext(ctx) }, expire: true, logMsg: "worker reap pass failed"},
		{name: "stop", respond: func(ctx context.Context, _ int) (int64, error) { return blockOnContext(ctx) }},
	} {
		t.Run(oc.name, func(t *testing.T) {
			h := newReapHarness(t, pools, oc.respond)
			var releasedAtLog atomic.Bool
			if oc.logMsg != "" {
				h.logs.onMessage(oc.logMsg, func() { releasedAtLog.Store(h.bounds.allReleased()) })
			}
			ctx, cancel := context.WithCancel(t.Context())
			result := startRun(ctx, t, h.testDaemon)
			<-h.reapTicker.created
			h.fireAndAwaitStart(t)
			if oc.expire {
				h.bounds.expire(0)
			}
			if oc.logMsg != "" {
				h.logs.waitForMessage(t, oc.logMsg)
				if !releasedAtLog.Load() {
					t.Error("bound not released before the pass was logged")
				}
			}
			cancel()
			requireReaperRunReturned(t, h, <-result, nil)
			if n := h.bounds.count(); n != 1 {
				t.Fatalf("bounds created = %d, want 1", n)
			}
			if d := h.bounds.duration(0); d != reapStepBound {
				t.Errorf("bound = %s, want %s", d, reapStepBound)
			}
			if !h.bounds.allReleased() {
				t.Error("bound not released")
			}
			if oc.expire {
				if err := h.steps.result(0); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("timed-out step returned %v, want context.DeadlineExceeded", err)
				}
				requireEntries(t, reaperEntries(h.logs), []wantEntry{reapFailedWarn(h.d, h.steps.result(0), 0)})
			}
			if oc.name == "stop" {
				if got := reaperEntries(h.logs); len(got) != 0 {
					t.Errorf("stopped pass logged %v, want nothing", describeEntries(got))
				}
			}
		})
	}
}

func TestActiveReaper_FailureDoesNotEndRun(t *testing.T) {
	pools, _, _ := testPools(t)
	h := newReapHarness(t, pools, func(context.Context, int) (int64, error) { return 0, errReapTest })
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	<-h.reapTicker.created
	for range 3 {
		h.fireAndAwait(t)
		h.wake <- struct{}{}
		if got := <-h.rec.dispatched; got != "wake" {
			t.Fatalf("dispatched %q, want wake", got)
		}
	}
	select {
	case err := <-result:
		t.Fatalf("Run returned %v after failed passes", err)
	default:
	}
	cancel()
	requireReaperRunReturned(t, h, <-result, nil)
	if n := h.steps.started.Load(); n != 3 {
		t.Errorf("steps = %d for 3 ticks, want 3 (no retry within a pass)", n)
	}
	h.requirePassesFollowTicks(t)
}

func TestActiveReaper_ProductionStepUsesMainPool(t *testing.T) {
	mainConn, heartbeatConn := newReapFakeConnector(nil), newReapFakeConnector(nil)
	pools := &db.Pools{Main: newReapFakeDB(t, mainConn), Heartbeat: newReapFakeDB(t, heartbeatConn)}
	td := newTestDaemon(t, pools)
	ft := newSchedTicker()
	td.d.newReaperTicker = ft.factory()
	td.d.reapExpired = td.d.reapOnMainPool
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
	if len(stmts) != 1 || stmts[0].query != expiryEnforcementStatement || len(stmts[0].args) != 0 {
		t.Errorf("Main pool statements = %v, want one expiryEnforcementStatement with no arguments", stmts)
	}
	if n := heartbeatConn.connections(); n != 0 {
		t.Errorf("Heartbeat pool connections = %d, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// TC-126
// ---------------------------------------------------------------------------

func TestActiveReaper_StartsAfterLoopStart(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newUninitTestDaemon(t)
	h := enableReaper(td, nil)
	var calls atomic.Int32
	var loggedFirst atomic.Bool
	factory := h.reapTicker.factory()
	td.d.newReaperTicker = func(d time.Duration) timerSource {
		calls.Add(1)
		loggedFirst.Store(td.logs.countMessage("worker loop started") == 1)
		return factory(d)
	}
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("reaper ticker created %d times by New and Init, want 0", n)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	<-h.reapTicker.created
	if n := h.steps.started.Load(); n != 0 {
		t.Errorf("steps before the first tick = %d, want 0", n)
	}
	h.fireAndAwait(t)
	cancel()
	requireReaperRunReturned(t, h, <-result, nil)
	if n := calls.Load(); n != 1 || !loggedFirst.Load() {
		t.Errorf("reaper ticker created %d times, after loop start = %v; want once, after", n, loggedFirst.Load())
	}
	h.requirePassesFollowTicks(t)
}

func TestActiveReaper_StopAlreadyRaisedStartsNothing(t *testing.T) {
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
			td.d.newReaperTicker = func(time.Duration) timerSource {
				calls.Add(1)
				return newFakeTicker()
			}
			td.d.reapExpired = func(context.Context) (int64, error) {
				t.Error("reap step ran with the stop already raised")
				return 0, nil
			}
			if err := tc.run(t, td); err != nil {
				t.Fatalf("Run() = %v", err)
			}
			if n := calls.Load(); n != 0 {
				t.Errorf("reaper ticker created %d times, want 0", n)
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

// reaperAtStop is what the reaper is doing when a stop-precedence trial raises the stop.
type reaperAtStop string

const (
	// reaperTickPending: no pass has run; from inside C() the stop is raised and a tick queued, so
	// both are ready when the select polls and post-receive stop check (4) may run.
	reaperTickPending reaperAtStop = "tick pending"
	// reaperStepRunning: a step blocked on its context, with a second tick queued behind it.
	reaperStepRunning reaperAtStop = "step running"
)

func TestActiveReaper_StopPrecedenceTrials(t *testing.T) {
	const trials = 1000
	for _, viaShutdown := range []bool{false, true} {
		for _, busy := range []bool{false, true} {
			for _, at := range []reaperAtStop{reaperTickPending, reaperStepRunning} {
				name := fmt.Sprintf("%s/%s/%s",
					map[bool]string{false: "root cancel", true: "Shutdown"}[viaShutdown],
					map[bool]string{false: "idle", true: "busy"}[busy],
					at)
				t.Run(name, func(t *testing.T) {
					pools, _, _ := testPools(t)
					for trial := range trials {
						reaperStopTrial(t, pools, trial, viaShutdown, busy, at)
						if t.Failed() {
							return
						}
					}
				})
			}
		}
	}
}

// reaperStopTrial runs one trial. With a tick pending no step may start at all; with a step
// running, that step's context must be cancelled and no second step may start.
func reaperStopTrial(t *testing.T, pools *db.Pools, trial int, viaShutdown, busy bool, at reaperAtStop) {
	t.Helper()
	h := newReapHarness(t, pools, func(ctx context.Context, call int) (int64, error) {
		if call > 1 {
			return 0, nil
		}
		return blockOnContext(ctx)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var shutdown <-chan error
	loopReady, hooked := make(chan struct{}), make(chan struct{})
	if at == reaperTickPending {
		h.reapTicker.onC = func() {
			<-loopReady
			shutdown = raiseStop(t, h.testDaemon, cancel, viaShutdown)
			h.reapTicker.tryFire()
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
	<-h.reapTicker.created
	wantSteps := int64(1)
	if at == reaperTickPending {
		wantSteps = 0
		<-hooked // shutdown is set before hooked closes
	} else {
		h.fireAndAwaitStart(t)
		if !h.reapTicker.tryFire() {
			t.Fatalf("trial %d: no tick could be queued behind the running step", trial)
		}
		shutdown = raiseStop(t, h.testDaemon, cancel, viaShutdown)
		<-h.steps.call(0).ctxDone // the running step's context is cancelled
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
	if n := h.steps.started.Load(); n != wantSteps {
		t.Fatalf("trial %d: %d steps started, want %d (none after the stop)", trial, n, wantSteps)
	}
	if !h.reapTicker.stopped.Load() {
		t.Fatalf("trial %d: reaper ticker not stopped", trial)
	}
	if n := h.d.liveGoroutines.Load(); n != 0 {
		t.Fatalf("trial %d: liveGoroutines = %d after Run returned, want 0", trial, n)
	}
	if got := reaperEntries(h.logs); len(got) != 0 {
		t.Fatalf("trial %d: reaper entries %v, want none", trial, describeEntries(got))
	}
}

func TestActiveReaper_ShutdownCancelsStepBeforeDrain(t *testing.T) {
	pools, _, _ := testPools(t)
	stepCancelled, drainSeen := make(chan struct{}), make(chan struct{})
	var h *reapHarness
	h = newReapHarness(t, pools, func(ctx context.Context, _ int) (int64, error) {
		<-ctx.Done()
		close(stepCancelled)
		<-h.drain.created // the step's context is cancelled before the drain timer exists
		close(drainSeen)  // and the drain timer exists while the step is still inside
		return 0, fmt.Errorf("test step: %w", ctx.Err())
	})
	b, result := startBusyRun(t.Context(), t, h.testDaemon)
	<-h.reapTicker.created
	h.fireAndAwaitStart(t)

	shutdown := raiseStop(t, h.testDaemon, nil, true)
	<-stepCancelled
	<-drainSeen
	close(b.release)
	requireReaperRunReturned(t, h, <-result, nil)
	if err := <-shutdown; err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	if n := h.steps.finished.Load(); n != 1 {
		t.Errorf("steps finished = %d when Run returned, want 1 (Run waited for the reaper)", n)
	}
	if got := reaperEntries(h.logs); len(got) != 0 {
		t.Errorf("stopped pass logged %v, want nothing", describeEntries(got))
	}
}

func TestActiveReaper_ExitedOnEveryStopPath(t *testing.T) {
	pools, _, _ := testPools(t)
	requireLastStopped := func(t *testing.T, h *reapHarness) {
		t.Helper()
		entries := h.logs.snapshot()
		if last := entries[len(entries)-1]; last.msg != "worker loop stopped" {
			t.Errorf("last entry %q, want \"worker loop stopped\"", last.msg)
		}
	}
	t.Run("idle stop", func(t *testing.T) {
		h := newReapHarness(t, pools, nil)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, h.testDaemon)
		<-h.reapTicker.created
		h.fireAndAwait(t)
		cancel()
		requireReaperRunReturned(t, h, <-result, nil)
		requireLastStopped(t, h)
	})
	t.Run("drain within bound", func(t *testing.T) {
		h := newReapHarness(t, pools, nil)
		ctx, cancel := context.WithCancel(t.Context())
		b, result := startBusyRun(ctx, t, h.testDaemon)
		<-h.reapTicker.created
		h.fireAndAwait(t)
		cancel()
		<-h.drain.created
		close(b.release)
		requireReaperRunReturned(t, h, <-result, nil)
		requireLastStopped(t, h)
	})
	t.Run("drain bound exceeded", func(t *testing.T) {
		h := newReapHarness(t, pools, nil)
		ctx, cancel := context.WithCancel(t.Context())
		_, result := startBusyRun(ctx, t, h.testDaemon)
		<-h.reapTicker.created
		h.fireAndAwait(t)
		cancel()
		<-h.drain.created
		h.drain.fire()
		requireReaperRunReturned(t, h, <-result, ErrShutdownDeadlineExceeded)
		requireLastStopped(t, h)
	})
}

func TestActiveReaper_ClosedTickSource(t *testing.T) {
	pools, _, _ := testPools(t)
	const closedMsg = "worker active reaper tick source closed"
	t.Run("no stop raised", func(t *testing.T) {
		h := newReapHarness(t, pools, nil)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, h.testDaemon)
		<-h.reapTicker.created
		h.reapTicker.closeSource()
		<-h.reapTicker.stoppedCh
		h.wake <- struct{}{}
		if got := <-h.rec.dispatched; got != "wake" {
			t.Fatalf("dispatched %q after the tick source closed, want wake", got)
		}
		cancel()
		requireReaperRunReturned(t, h, <-result, nil)
		if n := h.steps.started.Load(); n != 0 {
			t.Errorf("steps = %d after the tick source closed, want 0", n)
		}
		requireEntries(t, reaperEntries(h.logs), []wantEntry{{level: slog.LevelWarn, msg: closedMsg}})
	})
	t.Run("after stop observed", func(t *testing.T) {
		release := make(chan struct{})
		h := newReapHarness(t, pools, func(context.Context, int) (int64, error) {
			<-release
			return 0, nil
		})
		result := startRun(t.Context(), t, h.testDaemon)
		<-h.reapTicker.created
		h.fireAndAwaitStart(t)
		shutdown := raiseStop(t, h.testDaemon, nil, true)
		h.reapTicker.closeSource()
		close(release)
		requireReaperRunReturned(t, h, <-result, nil)
		if err := <-shutdown; err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
		if n := h.steps.started.Load(); n != 1 {
			t.Errorf("steps = %d, want 1", n)
		}
		if got := reaperEntries(h.logs); len(got) != 0 {
			t.Errorf("entries %v, want none", describeEntries(got))
		}
	})
	t.Run("after stop observed, idle at select", func(t *testing.T) {
		const trials = 200
		for _, viaShutdown := range []bool{false, true} {
			for trial := range trials {
				h := newReapHarness(t, pools, func(context.Context, int) (int64, error) {
					t.Errorf("trial %d: step ran after the stop", trial)
					return 0, nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				// From inside C(): raise the stop and close the source, so both are ready when the
				// select polls and the closed-source stop check may run.
				var shutdown <-chan error
				hooked := make(chan struct{})
				h.reapTicker.onC = func() {
					shutdown = raiseStop(t, h.testDaemon, cancel, viaShutdown)
					h.reapTicker.closeSource()
					close(hooked)
				}
				result := startRun(ctx, t, h.testDaemon)
				<-hooked // shutdown is set before hooked closes
				requireReaperRunReturned(t, h, <-result, nil)
				cancel()
				if err := <-shutdown; err != nil {
					t.Fatalf("trial %d: Shutdown() = %v", trial, err)
				}
				if got := reaperEntries(h.logs); len(got) != 0 {
					t.Fatalf("trial %d (shutdown %v): entries %v, want none", trial, viaShutdown, describeEntries(got))
				}
				if t.Failed() {
					return
				}
			}
		}
	})
}

// ---------------------------------------------------------------------------
// TC-127 (part 2)
// ---------------------------------------------------------------------------

func TestActiveReaper_LogSequence(t *testing.T) {
	pools, _, _ := testPools(t)
	// One entry per step, in call order. Passes (contract §4): 0; 1; 1000+3; a failure after a full
	// first step; a REAP_BOUND timeout; three more failures; 0; one failure; 2; one failure; then a
	// pass ended by the stop.
	type step struct {
		reaped  int64
		fail    bool
		timeout bool
	}
	script := []step{
		{reaped: 0},
		{reaped: 1},
		{reaped: reapStepLimit},
		{reaped: 3},
		{reaped: reapStepLimit},
		{fail: true},
		{timeout: true},
		{fail: true},
		{fail: true},
		{fail: true},
		{reaped: 0},
		{fail: true},
		{reaped: 2},
		{fail: true},
	}
	passSteps := []int64{1, 1, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1}
	const timeoutCall = 7
	h := newReapHarness(t, pools, func(ctx context.Context, call int) (int64, error) {
		if call > len(script) {
			return blockOnContext(ctx) // ended by Shutdown
		}
		s := script[call-1]
		switch {
		case s.timeout:
			<-ctx.Done()
			return 0, fmt.Errorf("worker: reap step: statement: %w", ctx.Err())
		case s.fail:
			return 0, fmt.Errorf("worker: reap step: statement: step %d: %w", call, errReapTest)
		default:
			return s.reaped, nil
		}
	})
	result := startRun(t.Context(), t, h.testDaemon)
	<-h.reapTicker.created
	for _, n := range passSteps {
		if h.steps.started.Load()+1 == timeoutCall {
			h.fireAndAwaitStart(t)
			h.bounds.expire(timeoutCall - 1)
			h.steps.finished.waitAtLeast(t, timeoutCall)
			continue
		}
		h.fireAndAwaitSteps(t, n)
	}
	h.fireAndAwaitStart(t)
	shutdown := raiseStop(t, h.testDaemon, nil, true)
	requireReaperRunReturned(t, h, <-result, nil)
	if err := <-shutdown; err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}

	if err := h.steps.result(timeoutCall - 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed-out step returned %v, want context.DeadlineExceeded", err)
	}
	e := func(call int) error { return h.steps.result(call - 1) }
	d := h.d
	requireEntries(t, reaperEntries(h.logs), []wantEntry{
		reapPassEntry(1),
		reapPassEntry(1003),
		reapFailedWarn(d, e(6), 1000),
		reapFailedDebug(d, e(7), 2, 0),
		reapFailedDebug(d, e(8), 3, 0),
		reapFailedDebug(d, e(9), 4, 0),
		reapFailedDebug(d, e(10), 5, 0),
		reapRecovered(5),
		reapFailedWarn(d, e(12), 0),
		reapRecovered(1),
		reapPassEntry(2),
		reapFailedWarn(d, e(14), 0),
	})
	// The exact sequence above also proves FR-014: the two idle passes (calls 1 and 11, the latter
	// only a recovery) wrote nothing at info level or above of their own.
}

func TestActiveReaper_LogsNeverRevealSecrets(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newUninitTestDaemon(t)
	cfg := validConfig()
	cfg.DatabaseURL = sentinelURL
	if err := td.d.Init(cfg, pools, td.logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	h := enableReaper(td, func(_ context.Context, call int) (int64, error) {
		if call <= 2 {
			return 0, fmt.Errorf("worker: reap step: statement: connect %s: password %s rejected: %w", sentinelURL, sentinelPassword, errReapTest)
		}
		return 1, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, h.testDaemon)
	<-h.reapTicker.created
	for range 3 {
		h.fireAndAwait(t)
	}
	h.reapTicker.closeSource()
	h.logs.waitForMessage(t, "worker active reaper tick source closed")
	cancel()
	requireReaperRunReturned(t, h, <-result, nil)

	if n := len(reaperEntries(h.logs)); n != 5 {
		t.Errorf("reaper entries = %d, want 5 (warn, debug, recovered, reaped, closed)", n)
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

// TestActiveReaper_ShutdownMidDrainIsStopped drives runActiveReaper outside Run (plan D-6), so the
// reaper's context stays live while the stop request, raised as Shutdown raises it, is visible.
func TestActiveReaper_ShutdownMidDrainIsStopped(t *testing.T) {
	for _, lastFailed := range []bool{false, true} {
		for _, failureRun := range []bool{false, true} {
			name := fmt.Sprintf("last step %s/%s",
				map[bool]string{false: "succeeded", true: "failed"}[lastFailed],
				map[bool]string{false: "no failure run", true: "failure run in progress"}[failureRun])
			t.Run(name, func(t *testing.T) {
				pools, _, _ := testPools(t)
				failingPasses := 0
				if failureRun {
					failingPasses = 2
				}
				wantSteps := failingPasses + 1
				if lastFailed {
					wantSteps++
				}
				var h *reapHarness
				h = newReapHarness(t, pools, func(_ context.Context, call int) (int64, error) {
					switch drainCall := call - failingPasses; {
					case drainCall <= 0:
						return 0, fmt.Errorf("worker: reap step: statement: step %d: %w", call, errReapTest)
					case drainCall == 1 && !lastFailed:
						requestStopNotRunning(h.testDaemon)
						return reapStepLimit, nil
					case drainCall == 1:
						return reapStepLimit, nil
					case drainCall == 2 && lastFailed:
						requestStopNotRunning(h.testDaemon)
						return 0, fmt.Errorf("worker: reap step: statement: step %d: %w", call, errReapTest)
					default:
						t.Errorf("step %d ran after the stop request", call)
						return 0, nil
					}
				})
				done := h.d.startGoroutine(t.Context(), h.d.runActiveReaper) // never cancelled by the test
				<-h.reapTicker.created
				for range failingPasses {
					h.fireAndAwait(t)
				}
				// The pass logs after its step returns: wait for the failure run's entries.
				h.logs.changed.waitUntil(t, func() bool { return len(reaperEntries(h.logs)) >= failingPasses })
				h.steps.fired.Add(1)
				h.reapTicker.fire()
				<-done
				if n := h.steps.started.Load(); n != int64(wantSteps) {
					t.Errorf("steps = %d, want %d (none after the stop request)", n, wantSteps)
				}
				if got := reaperEntries(h.logs); len(got) != failingPasses {
					t.Errorf("entries %v, want only the %d from earlier failing passes (the stopped pass logs nothing)",
						describeEntries(got), failingPasses)
				}
				if !h.reapTicker.stopped.Load() {
					t.Error("reaper ticker not stopped after the goroutine exited")
				}
				if n := h.d.liveGoroutines.Load(); n != 0 {
					t.Errorf("liveGoroutines = %d after the reaper exited, want 0", n)
				}
			})
		}
	}
}
