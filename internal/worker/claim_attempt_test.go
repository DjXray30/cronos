package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Claim-attempt test harness (014 research R-06). It reuses the S-12 and S-13 fixtures in
// daemon_test.go, listener_test.go and signal_test.go. No sleeps and no real timers: every wait is
// on a readiness channel, and absence is asserted only after Run has returned.
// ---------------------------------------------------------------------------

// claimRecorder replaces the Daemon's claim-attempt entry point. It records every attempt's trigger
// source in call order on attempts, counts attempts per source, and counts overlaps: attempts that
// started while another was still running. With block set, the first attempt blocks as a
// blockingHandler does; with block nil, every attempt returns at once.
type claimRecorder struct {
	attempts chan triggerSource
	wakes    atomic.Int32
	sweeps   atomic.Int32
	inFlight atomic.Int32
	overlaps atomic.Int32
	block    *blockingHandler
}

// newClaimRecorder returns a recorder whose attempts channel holds 256 sources, so no attempt in
// these tests blocks on the send.
func newClaimRecorder() *claimRecorder {
	return &claimRecorder{attempts: make(chan triggerSource, 256)}
}

// attempt is the recorder's claim-attempt entry point. It marks the attempt in flight (counting an
// overlap if another is already running), counts it by source, records the source, and then blocks
// if a blocking attempt is configured. The in-flight mark is dropped when it returns.
func (r *claimRecorder) attempt(ctx context.Context, source triggerSource) {
	if r.inFlight.Add(1) > 1 {
		r.overlaps.Add(1)
	}
	defer r.inFlight.Add(-1)
	switch source {
	case triggerWake:
		r.wakes.Add(1)
	case triggerSweep:
		r.sweeps.Add(1)
	}
	r.attempts <- source
	if r.block != nil {
		r.block.handle(ctx)
	}
}

// withBlockingAttempt makes the recorder's first attempt block until the returned handler's release
// is closed or the attempt's context is cancelled; later attempts return at once. Call it before Run.
func (r *claimRecorder) withBlockingAttempt(d *Daemon) *blockingHandler {
	r.block = newBlockingHandler(d)
	return r.block
}

// useProductionHandlers restores the production per-source handlers, claimOnWake and claimOnSweep,
// which the shared fixtures replace with dispatch recorders. attemptClaim stays the production
// claim attempt. Call it before Run.
func useProductionHandlers(td *testDaemon) {
	td.d.onWake = td.d.claimOnWake
	td.d.onSweep = td.d.claimOnSweep
}

// useClaimRecorder restores the production per-source handlers and replaces the claim-attempt entry
// point with a new recorder, which it returns. It works on both newTestDaemon and
// newListenerTestDaemon fixtures. Call it before Run.
func useClaimRecorder(td *testDaemon) *claimRecorder {
	useProductionHandlers(td)
	r := newClaimRecorder()
	td.d.attemptClaim = r.attempt
	return r
}

// expectAttempt receives the next recorded claim attempt and requires its source to be want.
func expectAttempt(t *testing.T, r *claimRecorder, want triggerSource) {
	t.Helper()
	if got := <-r.attempts; got != want {
		t.Fatalf("claim attempt source %q, want %q", got, want)
	}
}

// assertAttemptTotals requires exactly wakes wake-tagged and sweeps sweep-tagged attempts and no
// overlap. Call it only after Run has returned, so no attempt can still be starting.
func assertAttemptTotals(t *testing.T, r *claimRecorder, wakes, sweeps int32) {
	t.Helper()
	if w, s, o := r.wakes.Load(), r.sweeps.Load(), r.overlaps.Load(); w != wakes || s != sweeps || o != 0 {
		t.Fatalf("claim attempts wake=%d sweep=%d overlaps=%d, want wake=%d sweep=%d overlaps=0",
			w, s, o, wakes, sweeps)
	}
}

// ---------------------------------------------------------------------------
// User Story 1 (TC-85): a sweep firing starts a claim attempt whatever the listener's state.
// ---------------------------------------------------------------------------

// fireSweeps fires the sweep ticker n times, requiring a sweep-tagged claim attempt after each.
func fireSweeps(t *testing.T, td *testDaemon, r *claimRecorder, n int) {
	t.Helper()
	for range n {
		td.ticker.fire()
		expectAttempt(t, r, triggerSweep)
	}
}

func TestSweep_FiringsReachClaimAttempt(t *testing.T) {
	const firings = 100

	t.Run("production wake source, listener not yet established", func(t *testing.T) {
		pools, _, _ := testPools(t)
		l := newListenerTestDaemon(t, pools)
		r := useClaimRecorder(l.testDaemon)
		cancel, result := l.start(t)
		waitLoopRunning(t, l.testDaemon)
		l.connector.attempts.waitAtLeast(t, 1)
		fireSweeps(t, l.testDaemon, r, firings)
		l.stop(t, cancel, result)
		assertAttemptTotals(t, r, 0, firings)
		if n := l.logs.countMessage(msgEstablished); n != 0 {
			t.Errorf("%q logged %d times, want 0", msgEstablished, n)
		}
	})

	t.Run("wake source replaced, never delivers", func(t *testing.T) {
		pools, _, _ := testPools(t)
		td := newTestDaemon(t, pools)
		r := useClaimRecorder(td)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, td)
		waitLoopRunning(t, td)
		fireSweeps(t, td, r, firings)
		cancel()
		if err := <-result; err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
		assertAttemptTotals(t, r, 0, firings)
	})

	t.Run("wake source replaced and closed", func(t *testing.T) {
		pools, _, _ := testPools(t)
		td := newTestDaemon(t, pools)
		r := useClaimRecorder(td)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, td)
		waitLoopRunning(t, td)
		close(td.wake)
		td.logs.waitForMessage(t, "worker wake source closed")
		fireSweeps(t, td, r, firings)
		cancel()
		if err := <-result; err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
		assertAttemptTotals(t, r, 0, firings)
		if n := td.logs.countMessage("worker wake source closed"); n != 1 {
			t.Errorf("%q logged %d times, want 1", "worker wake source closed", n)
		}
	})
}

func TestSweep_ListenerFailingEveryConnection(t *testing.T) {
	const trials = 100
	const firings = 3
	pools, _, _ := testPools(t)
	for trial := range trials {
		t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
			l := newListenerTestDaemon(t, pools)
			l.connector.defaultErr = errFakeConnect
			r := useClaimRecorder(l.testDaemon)
			cancel, result := l.start(t)
			waitLoopRunning(t, l.testDaemon)
			for k := 1; k <= firings; k++ {
				l.connector.attempts.waitAtLeast(t, int64(k))
				l.ticker.fire()
				expectAttempt(t, r, triggerSweep)
				if k < firings {
					l.timers.waitCreated(t, int64(k))
					l.timers.fire()
				}
			}
			assertRunning(t, result)
			l.stop(t, cancel, result)
			assertAttemptTotals(t, r, 0, firings)
			if n := l.logs.countMessage(msgEstablished); n != 0 {
				t.Errorf("trial %d: %q logged %d times, want 0", trial, msgEstablished, n)
			}
		})
	}
}

func TestSweep_ListenerEstablishedNoNotification(t *testing.T) {
	pools, _, _ := testPools(t)
	conn := newFakeListenConn()
	l := newListenerTestDaemon(t, pools, connectStep{conn: conn})
	r := useClaimRecorder(l.testDaemon)
	cancel, result := l.start(t)
	l.logs.waitForMessageCount(t, msgEstablished, 1)
	expectAttempt(t, r, triggerWake)
	conn.waitForWaitCount(t, 1)
	waitLoopRunning(t, l.testDaemon)
	l.ticker.fire()
	expectAttempt(t, r, triggerSweep)
	l.stop(t, cancel, result)
	assertAttemptTotals(t, r, 1, 1)
}

// ---------------------------------------------------------------------------
// User Story 1 (TC-86): one entry point, trigger source and contention.
// ---------------------------------------------------------------------------

// sendTrigger delivers one trigger of the given source to the loop.
func sendTrigger(td *testDaemon, source triggerSource) {
	switch source {
	case triggerWake:
		td.wake <- struct{}{}
	case triggerSweep:
		td.ticker.fire()
	}
}

// stopAndRequireNil cancels the root and requires Run to return nil.
func stopAndRequireNil(t *testing.T, cancel context.CancelFunc, result <-chan error) {
	t.Helper()
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
}

func TestClaimAttempt_WakeAndSweepShareEntryPoint(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	r := useClaimRecorder(td)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	for _, source := range []triggerSource{
		triggerWake, triggerSweep, triggerWake, triggerWake, triggerSweep, triggerSweep, triggerWake,
	} {
		sendTrigger(td, source)
		expectAttempt(t, r, source)
	}
	stopAndRequireNil(t, cancel, result)
	assertAttemptTotals(t, r, 4, 3)
}

func TestClaimAttempt_Contention(t *testing.T) {
	cases := []struct {
		name          string
		first         triggerSource
		pending       []triggerSource
		wakes, sweeps int32
	}{
		{"sweep while wake blocked", triggerWake, []triggerSource{triggerSweep}, 1, 1},
		{"wake while sweep blocked", triggerSweep, []triggerSource{triggerWake}, 1, 1},
		{"wake and sweep both pending", triggerWake, []triggerSource{triggerWake, triggerSweep}, 2, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pools, _, _ := testPools(t)
			td := newTestDaemon(t, pools)
			r := useClaimRecorder(td)
			b := r.withBlockingAttempt(td.d)
			ctx, cancel := context.WithCancel(t.Context())
			result := startRun(ctx, t, td)
			waitLoopRunning(t, td)
			sendTrigger(td, tc.first)
			expectAttempt(t, r, tc.first)
			<-b.entered
			for _, source := range tc.pending {
				sendTrigger(td, source)
			}
			close(b.release)
			want := map[triggerSource]int{}
			for _, source := range tc.pending {
				want[source]++
			}
			for range tc.pending {
				got := <-r.attempts
				if want[got] == 0 {
					t.Fatalf("unexpected claim attempt source %q; still expected %v", got, want)
				}
				want[got]--
			}
			stopAndRequireNil(t, cancel, result)
			assertAttemptTotals(t, r, tc.wakes, tc.sweeps)
		})
	}
}

func TestSweep_FixedCadence(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	r := useClaimRecorder(td)
	var created atomic.Int32
	base := td.ticker.factory()
	td.d.newSweepTicker = func(d time.Duration) timerSource {
		created.Add(1)
		return base(d)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	for _, source := range []triggerSource{
		triggerWake, triggerWake, triggerSweep, triggerWake, triggerSweep,
		triggerWake, triggerWake, triggerSweep, triggerWake,
	} {
		sendTrigger(td, source)
		expectAttempt(t, r, source)
	}
	if td.ticker.stopped.Load() {
		t.Fatal("sweep ticker stopped by a wake while the loop was running")
	}
	stopAndRequireNil(t, cancel, result)
	if n := created.Load(); n != 1 {
		t.Errorf("sweep ticker created %d times, want 1", n)
	}
	if td.ticker.interval != 30*time.Second {
		t.Errorf("sweep interval %s, want 30s (LISTEN_FALLBACK_SWEEP_SECONDS)", td.ticker.interval)
	}
	assertAttemptTotals(t, r, 6, 3)
}

func TestClaimAttempt_ClosedSweepTickSource(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	r := useClaimRecorder(td)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	td.ticker.closeSource()
	td.logs.waitForMessage(t, "worker sweep tick source closed")
	for range 3 {
		td.wake <- struct{}{}
		expectAttempt(t, r, triggerWake)
	}
	stopAndRequireNil(t, cancel, result)
	if n := td.logs.countMessage("worker sweep tick source closed"); n != 1 {
		t.Errorf("%q logged %d times, want 1", "worker sweep tick source closed", n)
	}
	assertAttemptTotals(t, r, 3, 0)
}

// TestDaemonNew_HandlersReadAttemptClaimAtCallTime runs the handlers New wires up, not ones
// reinstalled by useProductionHandlers, with attemptClaim replaced after New returns. It fails if New
// captures attemptClaim in a closure (plan RK-1).
func TestDaemonNew_HandlersReadAttemptClaimAtCallTime(t *testing.T) {
	d := New()
	d.logger, _ = newRecordingLogger()
	r := newClaimRecorder()
	d.attemptClaim = r.attempt
	d.onWake(context.Background())
	d.onSweep(context.Background())
	assertAttemptTotals(t, r, 1, 1)
	expectAttempt(t, r, triggerWake)
	expectAttempt(t, r, triggerSweep)
}

// ---------------------------------------------------------------------------
// User Story 2 (TC-87): stop precedence, drain bound and release for claim attempts.
// ---------------------------------------------------------------------------

// assertSweepReleased requires, after Run has returned, that the sweep ticker was stopped and that
// no goroutine the Daemon started is still running.
func assertSweepReleased(t *testing.T, td *testDaemon) {
	t.Helper()
	if !td.ticker.stopped.Load() {
		t.Error("sweep ticker not stopped after Run returned")
	}
	if n := td.d.liveGoroutines.Load(); n != 0 {
		t.Errorf("%d Daemon goroutines still running after Run returned, want 0", n)
	}
}

func TestSweep_StopPrecedenceTrials(t *testing.T) {
	const trials = 1000
	pools, _, _ := testPools(t)

	t.Run("idle", func(t *testing.T) {
		for trial := range trials {
			td := newTestDaemon(t, pools)
			r := useClaimRecorder(td)
			ctx, cancel := context.WithCancel(t.Context())
			var result <-chan error
			if trial%2 == 0 {
				cancel()
				td.ticker.fire()
				result = startRun(ctx, t, td)
				waitLoopRunning(t, td)
			} else {
				result = startRun(ctx, t, td)
				waitLoopRunning(t, td)
				cancel()
				td.ticker.fire()
			}
			if err := <-result; err != nil {
				t.Fatalf("trial %d: Run() = %v, want nil", trial, err)
			}
			assertSweepReleased(t, td)
			if n := r.wakes.Load() + r.sweeps.Load(); n != 0 {
				t.Fatalf("trial %d: %d claim attempts after the stop, want 0", trial, n)
			}
		}
	})

	t.Run("busy", func(t *testing.T) {
		for trial := range trials {
			td := newTestDaemon(t, pools)
			r := useClaimRecorder(td)
			b := r.withBlockingAttempt(td.d)
			ctx, cancel := context.WithCancel(t.Context())
			result := startRun(ctx, t, td)
			waitLoopRunning(t, td)
			td.ticker.fire()
			expectAttempt(t, r, triggerSweep)
			<-b.entered
			td.ticker.fire()
			cancel()
			<-td.drain.created
			close(b.release)
			if err := <-result; err != nil {
				t.Fatalf("trial %d: Run() = %v, want nil", trial, err)
			}
			assertSweepReleased(t, td)
			if w, s, o := r.wakes.Load(), r.sweeps.Load(), r.overlaps.Load(); w != 0 || s != 1 || o != 0 {
				t.Fatalf("trial %d: claim attempts wake=%d sweep=%d overlaps=%d, want 0, 1 and 0",
					trial, w, s, o)
			}
		}
	})
}

func TestClaimAttempt_ContextSurvivesRootCancel(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	r := useClaimRecorder(td)
	b := r.withBlockingAttempt(td.d)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	td.ticker.fire()
	expectAttempt(t, r, triggerSweep)
	<-b.entered
	cancel()
	<-td.drain.created
	if err := b.ctxErr(); err != nil {
		t.Fatalf("claim attempt context error after root cancellation = %v, want nil", err)
	}
	close(b.release)
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if b.cancelled.Load() {
		t.Error("claim attempt context was cancelled within the drain bound")
	}
	assertSweepReleased(t, td)
}

func TestClaimAttempt_DrainBound(t *testing.T) {
	for _, source := range []triggerSource{triggerWake, triggerSweep} {
		for _, exceeded := range []bool{false, true} {
			name := string(source) + "/within bound"
			if exceeded {
				name = string(source) + "/bound exceeded"
			}
			t.Run(name, func(t *testing.T) {
				pools, _, _ := testPools(t)
				td := newTestDaemon(t, pools)
				r := useClaimRecorder(td)
				b := r.withBlockingAttempt(td.d)
				ctx, cancel := context.WithCancel(t.Context())
				result := startRun(ctx, t, td)
				waitLoopRunning(t, td)
				sendTrigger(td, source)
				expectAttempt(t, r, source)
				<-b.entered
				cancel()
				<-td.drain.created
				if exceeded {
					td.drain.fire()
					<-b.exited
					if !b.cancelled.Load() {
						t.Error("claim attempt context not cancelled when the drain bound expired")
					}
					assertDeadlineError(t, <-result)
				} else {
					if err := b.ctxErr(); err != nil {
						t.Fatalf("claim attempt context error within the drain bound = %v, want nil", err)
					}
					close(b.release)
					if err := <-result; err != nil {
						t.Fatalf("Run() = %v, want nil", err)
					}
					if b.cancelled.Load() {
						t.Error("claim attempt context cancelled within the drain bound")
					}
				}
				assertSweepReleased(t, td)
				var wakes, sweeps int32
				if source == triggerWake {
					wakes = 1
				} else {
					sweeps = 1
				}
				assertAttemptTotals(t, r, wakes, sweeps)
			})
		}
	}
}

func TestSweep_ResourceRelease(t *testing.T) {
	t.Run("idle root cancel after sweep attempts", func(t *testing.T) {
		pools, _, _ := testPools(t)
		td := newTestDaemon(t, pools)
		r := useClaimRecorder(td)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, td)
		waitLoopRunning(t, td)
		fireSweeps(t, td, r, 3)
		// The recorder sends before the attempt returns, so the loop may still be in awaitHandler.
		// Only nextEvent reads the wake source, so its closed warning proves the loop is idle again
		// before the stop ([ASSUMPTION] WAKE_CLOSE_PROVES_LOOP_IDLE).
		close(td.wake)
		td.logs.waitForMessage(t, "worker wake source closed")
		stopAndRequireNil(t, cancel, result)
		assertAttemptTotals(t, r, 0, 3)
		if n := td.drain.calls.Load(); n != 0 {
			t.Errorf("drain timer created %d times on an idle stop, want 0", n)
		}
		assertSweepReleased(t, td)
	})

	t.Run("idle Shutdown", func(t *testing.T) {
		pools, _, _ := testPools(t)
		td := newTestDaemon(t, pools)
		r := useClaimRecorder(td)
		result := startRun(t.Context(), t, td)
		waitLoopRunning(t, td)
		fireSweeps(t, td, r, 1)
		// Wait until the loop is idle again, as in the previous subtest, so Shutdown is an idle stop.
		close(td.wake)
		td.logs.waitForMessage(t, "worker wake source closed")
		if err := td.d.Shutdown(t.Context()); err != nil {
			t.Fatalf("Shutdown() = %v, want nil", err)
		}
		if err := <-result; err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
		assertAttemptTotals(t, r, 0, 1)
		if n := td.drain.calls.Load(); n != 0 {
			t.Errorf("drain timer created %d times on an idle Shutdown, want 0", n)
		}
		assertSweepReleased(t, td)
	})

	t.Run("drain within bound with blocked sweep attempt", func(t *testing.T) {
		pools, _, _ := testPools(t)
		td := newTestDaemon(t, pools)
		r := useClaimRecorder(td)
		b := r.withBlockingAttempt(td.d)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, td)
		waitLoopRunning(t, td)
		td.ticker.fire()
		expectAttempt(t, r, triggerSweep)
		<-b.entered
		cancel()
		<-td.drain.created
		close(b.release)
		if err := <-result; err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
		if n := b.live.Load(); n != 1 {
			t.Errorf("live Daemon goroutines during the attempt = %d, want 1 (the handler)", n)
		}
		if !td.drain.stopped.Load() {
			t.Error("drain timer not stopped after Run returned")
		}
		assertSweepReleased(t, td)
	})
}

// ---------------------------------------------------------------------------
// User Story 3 (TC-88): the production claim attempt, its log entries and its pool discipline.
// ---------------------------------------------------------------------------

func TestClaimAttempt_ProductionLogEntries(t *testing.T) {
	t.Run("direct", func(t *testing.T) {
		pools, _, _ := newClaimFakePools(t)
		d := New()
		logger, logs := newRecordingLogger()
		if err := d.Init(validConfig(), pools, logger, noopTracer()); err != nil {
			t.Fatalf("Init: %v", err)
		}
		d.attemptClaim(context.Background(), triggerSweep)
		d.attemptClaim(context.Background(), triggerWake)
		entries := logs.snapshot()
		if len(entries) != 2 {
			t.Fatalf("got %d log entries, want 2: %+v", len(entries), entries)
		}
		for i, want := range []string{"sweep", "wake"} {
			e := entries[i]
			if e.level != slog.LevelDebug || e.msg != "worker claim attempt" ||
				len(e.attrs) != 2 || e.attrs["source"] != any(want) || e.attrs["outcome"] != any("none") {
				t.Errorf("entry %d = %+v, want DEBUG %q with only source=%q and outcome=\"none\" (strings)",
					i, e, "worker claim attempt", want)
			}
		}
	})

	t.Run("idle run", func(t *testing.T) {
		const firings = 50
		pools, _, _ := newClaimFakePools(t)
		td := newTestDaemon(t, pools)
		useProductionHandlers(td)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, td)
		waitLoopRunning(t, td)
		for i := 1; i <= firings; i++ {
			td.ticker.fire()
			td.logs.waitForMessageCount(t, "worker claim attempt", i)
		}
		stopAndRequireNil(t, cancel, result)
		allowedInfo := map[string]bool{
			"worker loop started": true, "worker stop signal observed": true, "worker loop stopped": true,
		}
		attempts := 0
		for _, e := range td.logs.snapshot() {
			if e.msg == "worker claim attempt" {
				attempts++
				if e.level != slog.LevelDebug || len(e.attrs) != 2 ||
					e.attrs["source"] != any("sweep") || e.attrs["outcome"] != any("none") {
					t.Errorf("claim attempt entry %+v, want DEBUG with only source=\"sweep\" and outcome=\"none\"", e)
				}
			}
			if e.level >= slog.LevelInfo && !allowedInfo[e.msg] {
				t.Errorf("unexpected entry at %s: %q", e.level, e.msg)
			}
		}
		if attempts != firings {
			t.Errorf("%d claim attempt entries, want %d", attempts, firings)
		}
	})
}

func TestClaimAttempt_ProductionPoolDiscipline(t *testing.T) {
	pools, mainConn, heartbeatConn := newClaimFakePools(t)
	td := newTestDaemon(t, pools)
	useProductionHandlers(td)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	td.wake <- struct{}{}
	td.logs.waitForMessageCount(t, "worker claim attempt", 1)
	td.ticker.fire()
	td.logs.waitForMessageCount(t, "worker claim attempt", 2)
	stopAndRequireNil(t, cancel, result)
	if stmts := mainConn.recorded(); len(stmts) != 2 || stmts[0].query != claimStatement || stmts[1].query != claimStatement {
		t.Errorf("Main pool recorded %d statements, want 2 claim statements", len(stmts))
	}
	if h := heartbeatConn.counts().connects; h != 0 {
		t.Errorf("Heartbeat pool Connect calls = %d, want 0", h)
	}
	for name, p := range map[string]*sql.DB{"Main": pools.Main, "Heartbeat": pools.Heartbeat} {
		conn, err := p.Conn(cancelledContext())
		if conn != nil {
			_ = conn.Close()
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%s pool Conn(cancelled) = %v, want context.Canceled (pool must not be closed)", name, err)
		}
	}
}
