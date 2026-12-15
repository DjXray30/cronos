package worker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cronos/internal/config"
	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// Shared test harness (plan Note 7). No sleeps and no real timers: every wait
// is on a readiness channel.
// ---------------------------------------------------------------------------

type recordedEntry struct {
	level slog.Level
	msg   string
	attrs map[string]any
	// ordered holds the attributes in emission order: the logger's WithAttrs attributes first, then
	// the record's.
	ordered []slog.Attr
}

type logStore struct {
	mu      sync.Mutex
	entries []recordedEntry
	changed *broadcast
	hookMsg string
	hook    func()
}

// onMessage arms a one-shot hook that runs synchronously inside Handle when an entry with msg is
// recorded, outside the store lock and before the entry is appended, so no waiter sees the entry
// before the hook has run.
func (s *logStore) onMessage(msg string, hook func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hookMsg, s.hook = msg, hook
}

type recordingHandler struct {
	store *logStore
	attrs []slog.Attr
}

func (*recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any, len(h.attrs)+r.NumAttrs())
	ordered := make([]slog.Attr, 0, len(h.attrs)+r.NumAttrs())
	for _, a := range h.attrs {
		attrs[a.Key] = a.Value.Any()
		ordered = append(ordered, a)
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		ordered = append(ordered, a)
		return true
	})
	s := h.store
	s.mu.Lock()
	var hook func()
	if s.hook != nil && s.hookMsg == r.Message {
		hook, s.hook = s.hook, nil
	}
	s.mu.Unlock()
	// Run the hook before the entry is visible: a waiter can see an appended entry without a notify,
	// so a test that waits for msg and then reads what the hook stored must not observe the entry
	// first.
	if hook != nil {
		hook()
	}
	s.mu.Lock()
	s.entries = append(s.entries, recordedEntry{level: r.Level, msg: r.Message, attrs: attrs, ordered: ordered})
	s.mu.Unlock()
	s.changed.notify()
	return nil
}

func (h *recordingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	merged := append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &recordingHandler{store: h.store, attrs: merged}
}

func (h *recordingHandler) WithGroup(string) slog.Handler {
	return &recordingHandler{store: h.store, attrs: append([]slog.Attr{}, h.attrs...)}
}

func newRecordingLogger() (*slog.Logger, *logStore) {
	store := &logStore{changed: newBroadcast()}
	return slog.New(&recordingHandler{store: store}), store
}

// waitForMessage blocks until an entry with msg is recorded and returns the first such entry.
func (s *logStore) waitForMessage(t *testing.T, msg string) recordedEntry {
	t.Helper()
	var first recordedEntry
	s.waitUntil(t, func(entries []recordedEntry) bool {
		for _, e := range entries {
			if e.msg == msg {
				first = e // looked up under s.mu: waitUntil runs pred with the store locked
				return true
			}
		}
		return false
	})
	return first
}

// waitUntil blocks until pred holds for the recorded entries. pred runs under the store lock.
func (s *logStore) waitUntil(t *testing.T, pred func([]recordedEntry) bool) {
	t.Helper()
	s.changed.waitUntil(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return pred(s.entries)
	})
}

// waitForMessageCount blocks until at least n entries with msg are recorded.
func (s *logStore) waitForMessageCount(t *testing.T, msg string, n int) {
	t.Helper()
	s.changed.waitUntil(t, func() bool { return s.countMessage(msg) >= n })
}

func (s *logStore) countMessage(msg string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.entries {
		if e.msg == msg {
			n++
		}
	}
	return n
}

func (s *logStore) snapshot() []recordedEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedEntry(nil), s.entries...)
}

type fakeTicker struct {
	ch       chan time.Time
	created  chan struct{}
	interval time.Duration
	stopped  atomic.Bool
}

func newFakeTicker() *fakeTicker {
	return &fakeTicker{ch: make(chan time.Time, 1), created: make(chan struct{})}
}

func (f *fakeTicker) C() <-chan time.Time { return f.ch }
func (f *fakeTicker) Stop()               { f.stopped.Store(true) }
func (f *fakeTicker) fire()               { f.ch <- time.Time{} }
func (f *fakeTicker) closeSource()        { close(f.ch) }

func (f *fakeTicker) factory() func(time.Duration) timerSource {
	return func(d time.Duration) timerSource {
		f.interval = d
		close(f.created)
		return f
	}
}

type fakeDrainTimer struct {
	ch       chan time.Time
	created  chan struct{}
	calls    atomic.Int32
	duration time.Duration
	stopped  atomic.Bool
}

func newFakeDrainTimer() *fakeDrainTimer {
	return &fakeDrainTimer{ch: make(chan time.Time, 1), created: make(chan struct{})}
}

func (f *fakeDrainTimer) C() <-chan time.Time { return f.ch }
func (f *fakeDrainTimer) Stop()               { f.stopped.Store(true) }
func (f *fakeDrainTimer) fire()               { f.ch <- time.Time{} }

func (f *fakeDrainTimer) factory() func(time.Duration) timerSource {
	return func(d time.Duration) timerSource {
		if f.calls.Add(1) == 1 {
			f.duration = d
			close(f.created)
		}
		return f
	}
}

var errTestConnect = errors.New("test: connect refused")

type countingConnector struct {
	connects atomic.Int32
}

func (c *countingConnector) Connect(context.Context) (driver.Conn, error) {
	c.connects.Add(1)
	return nil, errTestConnect
}

func (*countingConnector) Driver() driver.Driver { return stubDriver{} }

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) { return nil, errTestConnect }

// testPools returns one unconnected pool pair per test function, built on counting connectors.
func testPools(t *testing.T) (pools *db.Pools, mainConn, heartbeatConn *countingConnector) {
	t.Helper()
	mainConn, heartbeatConn = &countingConnector{}, &countingConnector{}
	pools = &db.Pools{Main: sql.OpenDB(mainConn), Heartbeat: sql.OpenDB(heartbeatConn)}
	t.Cleanup(func() {
		_ = pools.Main.Close()
		_ = pools.Heartbeat.Close()
	})
	return pools, mainConn, heartbeatConn
}

func validConfig() *config.Config {
	return &config.Config{
		ListenFallbackSweepSeconds: 30, ShutdownTimeoutSeconds: 15,
		DatabaseURL: "postgres://worker-test.invalid/cronos", LeaseTTLSeconds: 30,
		HeartbeatIntervalSeconds: 10, MaxTaskAttempts: 3,
		ReaperIntervalSeconds: 1,
	}
}

type dispatchRecorder struct {
	wakes      atomic.Int32
	sweeps     atomic.Int32
	dispatched chan string
}

func newDispatchRecorder() *dispatchRecorder {
	return &dispatchRecorder{dispatched: make(chan string, 128)}
}

func (r *dispatchRecorder) wakeHandler() eventHandler {
	return func(context.Context) {
		r.wakes.Add(1)
		r.dispatched <- "wake"
	}
}

func (r *dispatchRecorder) sweepHandler() eventHandler {
	return func(context.Context) {
		r.sweeps.Add(1)
		r.dispatched <- "sweep"
	}
}

// blockingHandler blocks its first call until release is closed or its context is cancelled.
type blockingHandler struct {
	d         *Daemon
	calls     atomic.Int32
	entered   chan struct{}
	release   chan struct{}
	exited    chan struct{}
	cancelled atomic.Bool
	live      atomic.Int32
	ctxErr    func() error
}

func newBlockingHandler(d *Daemon) *blockingHandler {
	return &blockingHandler{
		d:       d,
		entered: make(chan struct{}),
		release: make(chan struct{}),
		exited:  make(chan struct{}),
	}
}

func (b *blockingHandler) handle(ctx context.Context) {
	if b.calls.Add(1) > 1 {
		return
	}
	b.live.Store(b.d.liveGoroutines.Load())
	b.ctxErr = ctx.Err
	close(b.entered)
	select {
	case <-b.release:
	case <-ctx.Done():
		b.cancelled.Store(true)
	}
	close(b.exited)
}

type testDaemon struct {
	d      *Daemon
	wake   chan struct{}
	ticker *fakeTicker
	drain  *fakeDrainTimer
	rec    *dispatchRecorder
	logger *slog.Logger
	logs   *logStore
}

func newUninitTestDaemon(t *testing.T) *testDaemon {
	t.Helper()
	logger, logs := newRecordingLogger()
	td := &testDaemon{
		d:      New(),
		wake:   make(chan struct{}, 64),
		ticker: newFakeTicker(),
		drain:  newFakeDrainTimer(),
		rec:    newDispatchRecorder(),
		logger: logger,
		logs:   logs,
	}
	td.d.wake = td.wake
	td.d.newSweepTicker = td.ticker.factory()
	td.d.newDrainTimer = td.drain.factory()
	td.d.onWake = td.rec.wakeHandler()
	td.d.onSweep = td.rec.sweepHandler()
	td.d.newBackoffScanTicker = nil
	td.d.newReaperTicker = nil
	return td
}

func newTestDaemon(t *testing.T, pools *db.Pools) *testDaemon {
	t.Helper()
	td := newUninitTestDaemon(t)
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return td
}

// withBlockingWake replaces the wake handler with a blockingHandler.
func (td *testDaemon) withBlockingWake() *blockingHandler {
	b := newBlockingHandler(td.d)
	td.d.onWake = b.handle
	return b
}

func startRun(ctx context.Context, t *testing.T, td *testDaemon) <-chan error {
	t.Helper()
	result := make(chan error, 1)
	go func() { result <- td.d.Run(ctx) }()
	return result
}

func waitLoopRunning(t *testing.T, td *testDaemon) {
	t.Helper()
	<-td.ticker.created
}

func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func (td *testDaemon) state() lifecycleState {
	td.d.mu.Lock()
	defer td.d.mu.Unlock()
	return td.d.state
}

var allSentinels = []error{
	ErrInvalidDependency, ErrAlreadyInitialized, ErrNotInitialized,
	ErrAlreadyRunning, ErrStopped, ErrShutdownDeadlineExceeded,
}

func matchesAnySentinel(err error) bool {
	for _, s := range allSentinels {
		if errors.Is(err, s) {
			return true
		}
	}
	return false
}

// sameError reports whether a and b are the same error value. Identity, not errors.Is, is what the
// outcome-precedence checks (FR-016) and the "returned as is" sentinels require.
func sameError(a, b error) bool { return any(a) == any(b) }

func isShutdownWaitError(err error) bool {
	return err != nil && errors.Is(err, context.Canceled) && !matchesAnySentinel(err)
}

// startBusyRun starts Run with a blocking wake handler and waits until the handler is running.
func startBusyRun(ctx context.Context, t *testing.T, td *testDaemon) (b *blockingHandler, result <-chan error) {
	t.Helper()
	b = td.withBlockingWake()
	result = startRun(ctx, t, td)
	waitLoopRunning(t, td)
	td.wake <- struct{}{}
	<-b.entered
	return b, result
}

func assertDeadlineError(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrShutdownDeadlineExceeded) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run() = %v, want ErrShutdownDeadlineExceeded and context.DeadlineExceeded", err)
	}
	if !strings.Contains(err.Error(), "SHUTDOWN_TIMEOUT_SECONDS") {
		t.Errorf("error %q does not name SHUTDOWN_TIMEOUT_SECONDS", err)
	}
}

// ---------------------------------------------------------------------------
// User Story 1: Init, idle run and stop.
// ---------------------------------------------------------------------------

func TestDaemonInit_RejectsInvalidDependencies(t *testing.T) {
	pools, mainConn, heartbeatConn := testPools(t)
	logger, _ := newRecordingLogger()
	withSweep := func(n int) *config.Config {
		c := validConfig()
		c.ListenFallbackSweepSeconds = n
		return c
	}
	withShutdown := func(n int) *config.Config {
		c := validConfig()
		c.ShutdownTimeoutSeconds = n
		return c
	}
	withURL := func(u string) *config.Config {
		c := validConfig()
		c.DatabaseURL = u
		return c
	}
	withLeaseTTL := func(n int, u string) *config.Config {
		c := validConfig()
		c.LeaseTTLSeconds = n
		c.DatabaseURL = u
		return c
	}
	tests := []struct {
		name   string
		cfg    *config.Config
		pools  *db.Pools
		logger *slog.Logger
		want   string
	}{
		{"nil config", nil, pools, logger, "configuration is nil"},
		{"sweep zero", withSweep(0), pools, logger, "LISTEN_FALLBACK_SWEEP_SECONDS must be greater than 0 (got 0)"},
		{"sweep negative", withSweep(-1), pools, logger, "LISTEN_FALLBACK_SWEEP_SECONDS must be greater than 0 (got -1)"},
		{"shutdown zero", withShutdown(0), pools, logger, "SHUTDOWN_TIMEOUT_SECONDS must be greater than 0 (got 0)"},
		{"nil pools", validConfig(), nil, logger, "Datastore pools are nil"},
		{"nil main", validConfig(), &db.Pools{Heartbeat: pools.Heartbeat}, logger, "Main pool is nil"},
		{"nil heartbeat", validConfig(), &db.Pools{Main: pools.Main}, logger, "Heartbeat pool is nil"},
		{"nil logger", validConfig(), pools, nil, "logger is nil"},
		{"empty DATABASE_URL", withURL(""), pools, logger, "DATABASE_URL"},
		{"whitespace DATABASE_URL", withURL("  \t"), pools, logger, "DATABASE_URL"},
		{"empty DATABASE_URL after nil logger", withURL(""), pools, nil, "logger is nil"},
		{"whitespace DATABASE_URL after nil logger", withURL("  \t"), pools, nil, "logger is nil"},
		{"lease TTL zero", withLeaseTTL(0, validConfig().DatabaseURL), pools, logger, "LEASE_TTL_SECONDS must be greater than 0 (got 0)"},
		{"lease TTL negative", withLeaseTTL(-1, validConfig().DatabaseURL), pools, logger, "LEASE_TTL_SECONDS must be greater than 0 (got -1)"},
		{"lease TTL zero after empty DATABASE_URL", withLeaseTTL(0, ""), pools, logger, "DATABASE_URL is empty"},
		{"heartbeat interval zero", func() *config.Config { c := validConfig(); c.HeartbeatIntervalSeconds = 0; return c }(), pools, logger, "HEARTBEAT_INTERVAL_SECONDS must be greater than 0 (got 0)"},
		{"heartbeat interval negative", func() *config.Config { c := validConfig(); c.HeartbeatIntervalSeconds = -1; return c }(), pools, logger, "HEARTBEAT_INTERVAL_SECONDS must be greater than 0 (got -1)"},
		{"heartbeat interval exactly half lease TTL", func() *config.Config { c := validConfig(); c.HeartbeatIntervalSeconds = 15; return c }(), pools, logger, "HEARTBEAT_INTERVAL_SECONDS must be less than LEASE_TTL_SECONDS / 2 (got 15 and 30)"},
		{"heartbeat interval more than half lease TTL", func() *config.Config { c := validConfig(); c.HeartbeatIntervalSeconds = 20; return c }(), pools, logger, "HEARTBEAT_INTERVAL_SECONDS must be less than LEASE_TTL_SECONDS / 2 (got 20 and 30)"},
		{"heartbeat interval zero after lease TTL zero", func() *config.Config {
			c := validConfig()
			c.HeartbeatIntervalSeconds, c.LeaseTTLSeconds = 0, 0
			return c
		}(), pools, logger, "LEASE_TTL_SECONDS must be greater than 0 (got 0)"},
		{"max task attempts zero", func() *config.Config { c := validConfig(); c.MaxTaskAttempts = 0; return c }(), pools, logger, "MAX_TASK_ATTEMPTS must be greater than 0 (got 0)"},
		{"max task attempts negative", func() *config.Config { c := validConfig(); c.MaxTaskAttempts = -1; return c }(), pools, logger, "MAX_TASK_ATTEMPTS must be greater than 0 (got -1)"},
		{"reaper interval zero", func() *config.Config { c := validConfig(); c.ReaperIntervalSeconds = 0; return c }(), pools, logger, "REAPER_INTERVAL_SECONDS must be greater than 0 (got 0)"},
		{"reaper interval negative", func() *config.Config { c := validConfig(); c.ReaperIntervalSeconds = -1; return c }(), pools, logger, "REAPER_INTERVAL_SECONDS must be greater than 0 (got -1)"},
		{"max task attempts before reaper interval zero", func() *config.Config {
			c := validConfig()
			c.MaxTaskAttempts = 0
			c.ReaperIntervalSeconds = 0
			return c
		}(), pools, logger, "MAX_TASK_ATTEMPTS must be greater than 0 (got 0)"},
		{"max task attempts before reaper interval negative", func() *config.Config {
			c := validConfig()
			c.MaxTaskAttempts = 0
			c.ReaperIntervalSeconds = -1
			return c
		}(), pools, logger, "MAX_TASK_ATTEMPTS must be greater than 0 (got 0)"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			td := newUninitTestDaemon(t)
			err := td.d.Init(tc.cfg, tc.pools, tc.logger, noopTracer())
			if !errors.Is(err, ErrInvalidDependency) {
				t.Fatalf("Init() = %v, want ErrInvalidDependency", err)
			}
			if !strings.HasPrefix(err.Error(), "worker: invalid dependency: ") || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Init() error %q, want prefix %q and text %q", err, "worker: invalid dependency: ", tc.want)
			}
			if got := td.state(); got != stateUninitialized {
				t.Errorf("state = %d, want Uninitialized", got)
			}
			if err := td.d.Run(t.Context()); !errors.Is(err, ErrNotInitialized) {
				t.Errorf("Run() after failed Init = %v, want ErrNotInitialized", err)
			}
		})
	}
	if n := mainConn.connects.Load() + heartbeatConn.connects.Load(); n != 0 {
		t.Errorf("Init dialed the Datastore %d times, want 0", n)
	}
}

func TestDaemonInit_RetryAfterFailure(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newUninitTestDaemon(t)
	if err := td.d.Init(validConfig(), &db.Pools{Main: pools.Main}, td.logger, noopTracer()); !errors.Is(err, ErrInvalidDependency) {
		t.Fatalf("Init(nil Heartbeat) = %v, want ErrInvalidDependency", err)
	}
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); err != nil {
		t.Fatalf("Init(valid) after failure = %v, want nil", err)
	}
	if got := td.state(); got != stateInitialized {
		t.Errorf("state = %d, want Initialized", got)
	}
}

func TestDaemonInit_Repeated(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("second Init = %v, want ErrAlreadyInitialized", err)
	}
	if got := td.state(); got != stateInitialized {
		t.Errorf("state = %d, want Initialized", got)
	}
}

func TestDaemonRun_AlreadyCancelledRoot(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	// Neither the wake source nor the fake ticker delivers anything (US-1 AS3).
	if err := td.d.Run(cancelledContext()); err != nil {
		t.Fatalf("Run(cancelled) = %v, want nil", err)
	}
	if w, s := td.rec.wakes.Load(), td.rec.sweeps.Load(); w != 0 || s != 0 {
		t.Errorf("dispatches wake=%d sweep=%d, want 0 and 0", w, s)
	}
	if n := td.drain.calls.Load(); n != 0 {
		t.Errorf("drain timer created %d times, want 0", n)
	}
}

func TestDaemonRun_IdleStopSkipsDrainBound(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if n := td.drain.calls.Load(); n != 0 {
		t.Errorf("drain timer created %d times, want 0", n)
	}
}

func TestDaemonLogs_LoopLifecycleEntries(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}

	want := []string{"worker loop started", "worker stop signal observed", "worker loop stopped"}
	var got []recordedEntry
	for _, e := range td.logs.snapshot() {
		for _, w := range want {
			if e.msg == w {
				got = append(got, e)
			}
		}
	}
	if len(got) != len(want) {
		t.Fatalf("lifecycle entries = %+v, want %v", got, want)
	}
	for i, e := range got {
		if e.msg != want[i] || e.level != slog.LevelInfo {
			t.Errorf("entry %d = %s %q, want INFO %q", i, e.level, e.msg, want[i])
		}
	}
	if v := got[0].attrs["sweep_interval"]; v != 30*time.Second {
		t.Errorf("sweep_interval = %v, want 30s", v)
	}
	if v := got[0].attrs["shutdown_timeout"]; v != 15*time.Second {
		t.Errorf("shutdown_timeout = %v, want 15s", v)
	}
}

func TestDaemonRun_HoldsPoolsWithoutUseOrClose(t *testing.T) {
	pools, mainConn, heartbeatConn := testPools(t)
	td := newTestDaemon(t, pools)
	if td.d.pools != pools {
		t.Fatal("Daemon does not hold the pools passed to Init")
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if m, h := mainConn.connects.Load(), heartbeatConn.connects.Load(); m != 0 || h != 0 {
		t.Errorf("Connect calls main=%d heartbeat=%d, want 0 and 0", m, h)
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

// ---------------------------------------------------------------------------
// User Story 2: multiplexing and stop precedence.
// ---------------------------------------------------------------------------

func TestDaemonRun_WakeDispatch(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	const k = 5
	for range k {
		td.wake <- struct{}{}
		if got := <-td.rec.dispatched; got != "wake" {
			t.Fatalf("dispatched %q, want wake", got)
		}
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if w, s := td.rec.wakes.Load(), td.rec.sweeps.Load(); w != k || s != 0 {
		t.Errorf("dispatches wake=%d sweep=%d, want %d and 0", w, s, k)
	}
}

func TestDaemonRun_SweepDispatch(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	if td.ticker.interval != 30*time.Second {
		t.Errorf("sweep ticker interval = %s, want 30s", td.ticker.interval)
	}
	const n = 5
	for range n {
		td.ticker.fire()
		if got := <-td.rec.dispatched; got != "sweep" {
			t.Fatalf("dispatched %q, want sweep", got)
		}
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if w, s := td.rec.wakes.Load(), td.rec.sweeps.Load(); w != 0 || s != n {
		t.Errorf("dispatches wake=%d sweep=%d, want 0 and %d", w, s, n)
	}
}

func TestDaemonRun_InterleavedDispatch(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	sequence := []string{"wake", "sweep", "wake", "wake", "sweep", "sweep", "wake"}
	for i, ev := range sequence {
		if ev == "wake" {
			td.wake <- struct{}{}
		} else {
			td.ticker.fire()
		}
		if got := <-td.rec.dispatched; got != ev {
			t.Fatalf("event %d dispatched %q, want %q", i, got, ev)
		}
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if w, s := td.rec.wakes.Load(), td.rec.sweeps.Load(); w != 4 || s != 3 {
		t.Errorf("dispatches wake=%d sweep=%d, want 4 and 3", w, s)
	}
}

func TestDaemonRun_StopPrecedenceTrials(t *testing.T) {
	const trials = 1000
	pools, _, _ := testPools(t)

	t.Run("busy", func(t *testing.T) {
		for trial := range trials {
			td := newTestDaemon(t, pools)
			ctx, cancel := context.WithCancel(t.Context())
			b, result := startBusyRun(ctx, t, td)
			for range 5 {
				td.wake <- struct{}{}
			}
			td.ticker.fire()
			cancel()
			close(b.release)
			if err := <-result; err != nil {
				t.Fatalf("trial %d: Run() = %v, want nil", trial, err)
			}
			if total := b.calls.Load() + td.rec.wakes.Load() + td.rec.sweeps.Load(); total != 1 {
				t.Fatalf("trial %d: %d dispatches, want 1", trial, total)
			}
		}
	})

	t.Run("idle", func(t *testing.T) {
		for trial := range trials {
			td := newTestDaemon(t, pools)
			ctx, cancel := context.WithCancel(t.Context())
			var result <-chan error
			if trial%2 == 0 {
				// Stop raised and events pending before the loop starts.
				cancel()
				for range 5 {
					td.wake <- struct{}{}
				}
				td.ticker.fire()
				result = startRun(ctx, t, td)
				waitLoopRunning(t, td)
			} else {
				// Stop raised while the loop is idle, events arrive afterwards.
				result = startRun(ctx, t, td)
				waitLoopRunning(t, td)
				cancel()
				for range 5 {
					td.wake <- struct{}{}
				}
				td.ticker.fire()
			}
			if err := <-result; err != nil {
				t.Fatalf("trial %d: Run() = %v, want nil", trial, err)
			}
			if total := td.rec.wakes.Load() + td.rec.sweeps.Load(); total != 0 {
				t.Fatalf("trial %d: %d dispatches after stop, want 0", trial, total)
			}
		}
	})
}

// TestDaemonRun_StopPrecedenceAfterClosedSourceTrials drives the loop into the window that only the
// post-receive stop check guards: after a closed source, nextEvent re-enters the select without the
// top-of-iteration check, while the root is cancelled and a tick is queued (FR-011, TC-67).
func TestDaemonRun_StopPrecedenceAfterClosedSourceTrials(t *testing.T) {
	const trials = 1000
	pools, _, _ := testPools(t)
	for trial := range trials {
		td := newTestDaemon(t, pools)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, td)
		waitLoopRunning(t, td)
		td.logs.onMessage("worker wake source closed", func() {
			cancel()
			td.ticker.fire()
		})
		close(td.wake)
		if err := <-result; err != nil {
			t.Fatalf("trial %d: Run() = %v, want nil", trial, err)
		}
		if w, s := td.rec.wakes.Load(), td.rec.sweeps.Load(); w != 0 || s != 0 {
			t.Fatalf("trial %d: dispatches wake=%d sweep=%d, want 0 and 0", trial, w, s)
		}
		if n := td.logs.countMessage("worker wake source closed"); n != 1 {
			t.Fatalf("trial %d: %d wake-source warnings, want 1", trial, n)
		}
	}
}

func TestDaemonRun_HandlerContextSurvivesRootCancel(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	b, result := startBusyRun(ctx, t, td)
	cancel()
	<-td.drain.created
	if err := b.ctxErr(); err != nil {
		t.Errorf("handler ctx.Err() after root cancel = %v, want nil", err)
	}
	close(b.release)
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if b.cancelled.Load() {
		t.Error("handler context was cancelled, want it to survive root cancellation")
	}
}

func testClosedSource(t *testing.T, closeWake bool) {
	t.Helper()
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)

	warning, remaining := "worker sweep tick source closed", "wake"
	closedCount := &td.rec.sweeps
	if closeWake {
		warning, remaining = "worker wake source closed", "sweep"
		closedCount = &td.rec.wakes
		close(td.wake)
	} else {
		td.ticker.closeSource()
	}
	if e := td.logs.waitForMessage(t, warning); e.level != slog.LevelWarn {
		t.Errorf("%q logged at %s, want WARN", warning, e.level)
	}

	if remaining == "wake" {
		td.wake <- struct{}{}
	} else {
		td.ticker.fire()
	}
	if got := <-td.rec.dispatched; got != remaining {
		t.Fatalf("dispatched %q, want %q", got, remaining)
	}
	if n := closedCount.Load(); n != 0 {
		t.Errorf("closed source dispatched %d times, want 0", n)
	}
	if n := td.logs.countMessage(warning); n != 1 {
		t.Errorf("%q logged %d times, want 1", warning, n)
	}

	cancel()
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if n := td.logs.countMessage(warning); n != 1 {
		t.Errorf("after Run: %q logged %d times, want 1", warning, n)
	}
	if n := closedCount.Load(); n != 0 {
		t.Errorf("after Run: closed source dispatched %d times, want 0", n)
	}
}

func TestDaemonRun_ClosedWakeSource(t *testing.T) { testClosedSource(t, true) }

func TestDaemonRun_ClosedSweepTickSource(t *testing.T) { testClosedSource(t, false) }

func TestDaemonNew_ProductionHandlers(t *testing.T) {
	d := New()
	if d.wake == nil || d.wake != d.listener.wake {
		t.Error("production wake source is not the listener's channel")
	}
	if d.onWake == nil || d.onSweep == nil {
		t.Fatal("production handlers are nil")
	}
	pools, _, _ := newClaimFakePools(t)
	logger, logs := newRecordingLogger()
	if err := d.Init(validConfig(), pools, logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	d.onWake(context.Background())
	d.onSweep(context.Background())
	entries := logs.snapshot()
	if len(entries) != 2 {
		t.Fatalf("handlers logged %d entries, want 2: %+v", len(entries), entries)
	}
	for i, source := range []string{"wake", "sweep"} {
		e := entries[i]
		if e.level != slog.LevelDebug || e.msg != "worker claim attempt" || len(e.attrs) != 2 ||
			e.attrs["source"] != source || e.attrs["outcome"] != "none" {
			t.Errorf("entry %d = %s %q %v, want DEBUG \"worker claim attempt\" source=%s outcome=none", i, e.level, e.msg, e.attrs, source)
		}
	}
}

func TestDaemon_GoroutineCreationSites(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var goStmts []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok && (sel.Sel.Name == "AfterFunc" || sel.Sel.Name == "Go") {
				t.Errorf("%s: forbidden goroutine-starting selector %s", fset.Position(sel.Pos()), sel.Sel.Name)
			}
			return true
		})
		for _, decl := range file.Decls {
			fn, isFunc := decl.(*ast.FuncDecl)
			inStartGoroutine := isFunc && fn.Name.Name == "startGoroutine" && isDaemonPointerReceiver(fn)
			ast.Inspect(decl, func(n ast.Node) bool {
				if g, ok := n.(*ast.GoStmt); ok {
					pos := fset.Position(g.Pos()).String()
					if !inStartGoroutine {
						t.Errorf("%s: go statement outside (*Daemon).startGoroutine", pos)
					}
					goStmts = append(goStmts, pos)
				}
				return true
			})
		}
	}
	if len(goStmts) != 1 {
		t.Errorf("found %d go statements %v, want exactly 1 in (*Daemon).startGoroutine", len(goStmts), goStmts)
	}
}

func isDaemonPointerReceiver(fn *ast.FuncDecl) bool {
	if fn.Recv == nil || len(fn.Recv.List) != 1 {
		return false
	}
	star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	ident, ok := star.X.(*ast.Ident)
	return ok && ident.Name == "Daemon"
}

// ---------------------------------------------------------------------------
// User Story 3: bounded stop, Shutdown, lifecycle and resource release.
// ---------------------------------------------------------------------------

func TestDaemonRun_DrainWithinBound(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	b, result := startBusyRun(ctx, t, td)
	cancel()
	<-td.drain.created
	close(b.release)
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if b.cancelled.Load() {
		t.Error("handler was cancelled, want it to finish within the bound")
	}
	if !td.drain.stopped.Load() {
		t.Error("drain timer not stopped")
	}
	if n := b.calls.Load() + td.rec.wakes.Load() + td.rec.sweeps.Load(); n != 1 {
		t.Errorf("%d dispatches, want 1", n)
	}
}

// runDrainBoundExceeded drives one drain-bound expiry and returns Run's error.
func runDrainBoundExceeded(t *testing.T, td *testDaemon) (*blockingHandler, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b, result := startBusyRun(ctx, t, td)
	cancel()
	<-td.drain.created
	td.drain.fire()
	return b, <-result
}

func TestDaemonRun_DrainBoundExceeded(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	b, err := runDrainBoundExceeded(t, td)
	if td.drain.duration != 15*time.Second {
		t.Errorf("drain bound = %s, want 15s", td.drain.duration)
	}
	assertDeadlineError(t, err)
	if !b.cancelled.Load() {
		t.Error("handler did not observe cancellation")
	}
}

func TestDaemonRun_DrainBoundExceededTrials(t *testing.T) {
	pools, _, _ := testPools(t)
	others := []error{ErrInvalidDependency, ErrAlreadyInitialized, ErrNotInitialized, ErrAlreadyRunning, ErrStopped}
	for trial := range 1000 {
		td := newTestDaemon(t, pools)
		b, err := runDrainBoundExceeded(t, td)
		if !errors.Is(err, ErrShutdownDeadlineExceeded) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("trial %d: Run() = %v, want both deadline sentinels", trial, err)
		}
		for _, o := range others {
			if errors.Is(err, o) {
				t.Fatalf("trial %d: Run() = %v also matches %v", trial, err, o)
			}
		}
		if !b.cancelled.Load() {
			t.Fatalf("trial %d: handler did not observe cancellation", trial)
		}
	}
}

func TestDaemonLogs_DeadlineErrorEntry(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	b, result := startBusyRun(ctx, t, td)
	cancel()
	<-td.drain.created
	td.drain.fire()
	e := td.logs.waitForMessage(t, "worker shutdown deadline exceeded")
	select {
	case <-b.exited:
	default:
		t.Error("deadline entry recorded before the handler returned")
	}
	if e.level != slog.LevelError {
		t.Errorf("deadline entry level = %s, want ERROR", e.level)
	}
	if v := e.attrs["shutdown_timeout"]; v != 15*time.Second {
		t.Errorf("shutdown_timeout = %v, want 15s", v)
	}
	assertDeadlineError(t, <-result)
	if n := td.logs.countMessage("worker shutdown deadline exceeded"); n != 1 {
		t.Errorf("deadline entry logged %d times, want 1", n)
	}
}

func TestDaemonShutdown_DuringRun(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	result := startRun(t.Context(), t, td)
	waitLoopRunning(t, td)
	if err := td.d.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
}

func TestDaemonShutdown_ExpiredContextWhileHandlerBlocked(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	_, result := startBusyRun(t.Context(), t, td)
	err := td.d.Shutdown(cancelledContext())
	if !isShutdownWaitError(err) {
		t.Fatalf("Shutdown(cancelled) = %v, want a context.Canceled wait error matching no sentinel", err)
	}
	if !strings.Contains(err.Error(), "worker: shutdown wait ended before the daemon stopped") {
		t.Errorf("Shutdown error %q lacks the wait-ended text", err)
	}
	<-td.drain.created
	td.drain.fire()
	assertDeadlineError(t, <-result)
}

func TestDaemonShutdown_OutcomePrecedence(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	_, result := startBusyRun(t.Context(), t, td)
	// (1) Shutdown with an expired context while the handler is blocked.
	if err := td.d.Shutdown(cancelledContext()); !isShutdownWaitError(err) {
		t.Fatalf("step 1: Shutdown(cancelled) = %v, want a context.Canceled wait error", err)
	}
	// (2) The drain bound expires.
	<-td.drain.created
	td.drain.fire()
	// (3) Run returns the deadline error.
	runErr := <-result
	assertDeadlineError(t, runErr)
	// (4) Later Shutdown calls return the recorded outcome, whatever their context.
	if err := td.d.Shutdown(context.Background()); !sameError(err, runErr) {
		t.Errorf("step 4: Shutdown(background) = %v, want the Run error value", err)
	}
	if err := td.d.Shutdown(cancelledContext()); !sameError(err, runErr) {
		t.Errorf("step 4: Shutdown(cancelled) = %v, want the Run error value", err)
	}
}

func TestDaemonShutdown_BeforeInit(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newUninitTestDaemon(t)
	if err := td.d.Shutdown(cancelledContext()); err != nil {
		t.Fatalf("Shutdown(cancelled) before Init = %v, want nil", err)
	}
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); !errors.Is(err, ErrStopped) {
		t.Errorf("Init after Shutdown = %v, want ErrStopped", err)
	}
	if err := td.d.Run(t.Context()); !errors.Is(err, ErrStopped) {
		t.Errorf("Run after Shutdown = %v, want ErrStopped", err)
	}
}

func TestDaemonShutdown_BeforeRun(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	if err := td.d.Shutdown(cancelledContext()); err != nil {
		t.Fatalf("Shutdown(cancelled) before Run = %v, want nil", err)
	}
	td.wake <- struct{}{}
	if err := td.d.Run(t.Context()); !errors.Is(err, ErrStopped) {
		t.Errorf("Run after Shutdown = %v, want ErrStopped", err)
	}
	if n := td.rec.wakes.Load() + td.rec.sweeps.Load(); n != 0 {
		t.Errorf("%d dispatches, want 0", n)
	}
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); !errors.Is(err, ErrStopped) {
		t.Errorf("Init after Shutdown = %v, want ErrStopped", err)
	}
}

func TestDaemonShutdown_AfterRun(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	if err := td.d.Run(cancelledContext()); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if err := td.d.Shutdown(cancelledContext()); err != nil {
		t.Errorf("Shutdown(cancelled) after Run = %v, want nil", err)
	}
}

func TestDaemonShutdown_Repeated(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	result := startRun(t.Context(), t, td)
	waitLoopRunning(t, td)
	for i := range 3 {
		if err := td.d.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown #%d = %v, want nil", i+1, err)
		}
	}
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
}

func TestDaemonShutdown_Concurrent(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	result := startRun(t.Context(), t, td)
	waitLoopRunning(t, td)
	const callers = 16
	start := make(chan struct{})
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			<-start
			errs <- td.d.Shutdown(context.Background())
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("concurrent Shutdown = %v, want nil", err)
		}
	}
	if err := <-result; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
}

func TestDaemonShutdown_ExpiredContextNoLoop(t *testing.T) {
	pools, _, _ := testPools(t)

	uninit := newUninitTestDaemon(t)
	if err := uninit.d.Shutdown(cancelledContext()); err != nil {
		t.Errorf("Uninitialized: Shutdown(cancelled) = %v, want nil", err)
	}

	initialized := newTestDaemon(t, pools)
	if err := initialized.d.Shutdown(cancelledContext()); err != nil {
		t.Errorf("Initialized: Shutdown(cancelled) = %v, want nil", err)
	}

	stopped := newTestDaemon(t, pools)
	if err := stopped.d.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown(background) = %v", err)
	}
	if err := stopped.d.Shutdown(cancelledContext()); err != nil {
		t.Errorf("Stopped: Shutdown(cancelled) = %v, want nil", err)
	}
}

func TestDaemonStop_SingleSequence_RootThenShutdown(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	_, result := startBusyRun(ctx, t, td)
	cancel()
	<-td.drain.created
	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- td.d.Shutdown(context.Background()) }()
	<-td.d.stopRequested
	if n := td.drain.calls.Load(); n != 1 {
		t.Errorf("drain timer created %d times after the second stop signal, want 1", n)
	}
	td.drain.fire()
	runErr := <-result
	assertDeadlineError(t, runErr)
	if err := <-shutdownErr; !sameError(err, runErr) {
		t.Errorf("waiting Shutdown = %v, want the Run error value", err)
	}
	if n := td.drain.calls.Load(); n != 1 {
		t.Errorf("drain timer created %d times, want 1", n)
	}
}

func TestDaemonStop_SingleSequence_ShutdownThenRoot(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newTestDaemon(t, pools)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, result := startBusyRun(ctx, t, td)
	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- td.d.Shutdown(context.Background()) }()
	<-td.d.stopRequested
	<-td.drain.created
	cancel()
	if n := td.drain.calls.Load(); n != 1 {
		t.Errorf("drain timer created %d times after the second stop signal, want 1", n)
	}
	td.drain.fire()
	runErr := <-result
	assertDeadlineError(t, runErr)
	if err := <-shutdownErr; !sameError(err, runErr) {
		t.Errorf("waiting Shutdown = %v, want the Run error value", err)
	}
	if n := td.drain.calls.Load(); n != 1 {
		t.Errorf("drain timer created %d times, want 1", n)
	}
}

// bringTo returns a fresh test daemon in state s, plus the result channel of the pre-started Run
// when s is Running (nil otherwise).
func bringTo(root context.Context, t *testing.T, pools *db.Pools, s lifecycleState) (td *testDaemon, preRun <-chan error) {
	t.Helper()
	if s == stateUninitialized {
		return newUninitTestDaemon(t), nil
	}
	td = newTestDaemon(t, pools)
	switch s {
	case stateRunning:
		preRun = startRun(root, t, td)
		waitLoopRunning(t, td)
		return td, preRun
	case stateStopped:
		if err := td.d.Shutdown(root); err != nil {
			t.Fatalf("Shutdown to reach Stopped: %v", err)
		}
	default:
	}
	return td, nil
}

func TestDaemonLifecycleTable(t *testing.T) {
	pools, _, _ := testPools(t)
	invalidPools := &db.Pools{Main: pools.Main}

	t.Run("Uninitialized", func(t *testing.T) { lifecycleCellsUninitialized(t, pools, invalidPools) })
	t.Run("Initialized", func(t *testing.T) { lifecycleCellsInitialized(t, pools) })
	t.Run("Running", func(t *testing.T) { lifecycleCellsRunning(t, pools) })
	t.Run("Stopped", func(t *testing.T) { lifecycleCellsStopped(t, pools) })
}

func lifecycleCellsUninitialized(t *testing.T, pools, invalidPools *db.Pools) {
	t.Helper()
	td, _ := bringTo(t.Context(), t, pools, stateUninitialized)
	if err := td.d.Init(validConfig(), invalidPools, td.logger, noopTracer()); !errors.Is(err, ErrInvalidDependency) || td.state() != stateUninitialized {
		t.Errorf("Init(invalid) = %v state %d, want ErrInvalidDependency and Uninitialized", err, td.state())
	}
	if err := td.d.Run(t.Context()); !errors.Is(err, ErrNotInitialized) || td.state() != stateUninitialized {
		t.Errorf("Run = %v state %d, want ErrNotInitialized and Uninitialized", err, td.state())
	}
	if n := td.rec.wakes.Load() + td.rec.sweeps.Load(); n != 0 {
		t.Errorf("Run dispatched %d events, want 0", n)
	}
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); err != nil || td.state() != stateInitialized {
		t.Errorf("Init(valid) = %v state %d, want nil and Initialized", err, td.state())
	}
	td2, _ := bringTo(t.Context(), t, pools, stateUninitialized)
	if err := td2.d.Shutdown(cancelledContext()); err != nil || td2.state() != stateStopped {
		t.Errorf("Shutdown(expired) = %v state %d, want nil and Stopped", err, td2.state())
	}
}

func lifecycleCellsInitialized(t *testing.T, pools *db.Pools) {
	t.Helper()
	td, _ := bringTo(t.Context(), t, pools, stateInitialized)
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); !errors.Is(err, ErrAlreadyInitialized) || td.state() != stateInitialized {
		t.Errorf("Init = %v state %d, want ErrAlreadyInitialized and Initialized", err, td.state())
	}
	if err := td.d.Init(nil, nil, nil, noopTracer()); !errors.Is(err, ErrAlreadyInitialized) {
		t.Errorf("Init(nil, nil, nil) = %v, want ErrAlreadyInitialized (state check first)", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := startRun(ctx, t, td)
	waitLoopRunning(t, td)
	if got := td.state(); got != stateRunning {
		t.Errorf("state after Run = %d, want Running", got)
	}
	cancel()
	if err := <-result; err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
	td2, _ := bringTo(t.Context(), t, pools, stateInitialized)
	if err := td2.d.Shutdown(cancelledContext()); err != nil || td2.state() != stateStopped {
		t.Errorf("Shutdown(expired) = %v state %d, want nil and Stopped", err, td2.state())
	}
}

func lifecycleCellsRunning(t *testing.T, pools *db.Pools) {
	t.Helper()
	td, result := bringTo(t.Context(), t, pools, stateRunning)
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); !errors.Is(err, ErrAlreadyInitialized) || td.state() != stateRunning {
		t.Errorf("Init = %v state %d, want ErrAlreadyInitialized and Running", err, td.state())
	}
	if err := td.d.Init(nil, nil, nil, noopTracer()); !errors.Is(err, ErrAlreadyInitialized) {
		t.Errorf("Init(nil, nil, nil) = %v, want ErrAlreadyInitialized (state check first)", err)
	}
	if err := td.d.Run(t.Context()); !errors.Is(err, ErrAlreadyRunning) || td.state() != stateRunning {
		t.Errorf("concurrent Run = %v state %d, want ErrAlreadyRunning and Running", err, td.state())
	}
	td.wake <- struct{}{}
	if got := <-td.rec.dispatched; got != "wake" {
		t.Errorf("active Run dispatched %q after refused calls, want wake", got)
	}
	if err := td.d.Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown(background) = %v, want nil", err)
	}
	if err := <-result; err != nil {
		t.Errorf("Run = %v, want nil", err)
	}

	td2, result2 := bringTo(t.Context(), t, pools, stateRunning)
	if err := td2.d.Shutdown(cancelledContext()); err != nil && !isShutdownWaitError(err) {
		t.Errorf("Shutdown(expired) while Running = %v, want nil or a context.Canceled wait error", err)
	}
	if err := <-result2; err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
}

func lifecycleCellsStopped(t *testing.T, pools *db.Pools) {
	t.Helper()
	td, _ := bringTo(t.Context(), t, pools, stateStopped)
	if err := td.d.Init(validConfig(), pools, td.logger, noopTracer()); !errors.Is(err, ErrStopped) || td.state() != stateStopped {
		t.Errorf("Init = %v state %d, want ErrStopped and Stopped", err, td.state())
	}
	if err := td.d.Init(nil, nil, nil, noopTracer()); !errors.Is(err, ErrStopped) {
		t.Errorf("Init(nil, nil, nil) = %v, want ErrStopped (state check first)", err)
	}
	td.wake <- struct{}{}
	if err := td.d.Run(t.Context()); !errors.Is(err, ErrStopped) || td.state() != stateStopped {
		t.Errorf("Run = %v state %d, want ErrStopped and Stopped", err, td.state())
	}
	if n := td.rec.wakes.Load() + td.rec.sweeps.Load(); n != 0 {
		t.Errorf("Run dispatched %d events, want 0", n)
	}
	if err := td.d.Shutdown(cancelledContext()); err != nil {
		t.Errorf("Shutdown(expired) = %v, want the recorded outcome nil", err)
	}
}

// Call indices of the SC-007 concurrent call set.
const (
	callInitValidA = iota
	callInitValidB
	callInitInvalid
	callRunA
	callRunB
	callShutdownBackground
	callShutdownCancelled
	callCount
)

var callNames = [callCount]string{
	"Init(valid)#1", "Init(valid)#2", "Init(invalid)", "Run#1", "Run#2", "Shutdown(background)", "Shutdown(cancelled)",
}

// legalResult reports whether err is a legal result of call c for a trial starting in state s
// (research R-11 per-call oracle).
func legalResult(c int, s lifecycleState, err error, results *[callCount]error) bool {
	switch c {
	case callInitValidA, callInitValidB:
		otherSucceeded := results[callInitValidA+callInitValidB-c] == nil
		return legalInitResult(s, err, true, otherSucceeded)
	case callInitInvalid:
		return legalInitResult(s, err, false, false)
	case callRunA, callRunB:
		return legalRunResult(s, err)
	case callShutdownBackground:
		return err == nil
	default: // callShutdownCancelled
		return err == nil || (s != stateStopped && isShutdownWaitError(err))
	}
}

func legalInitResult(s lifecycleState, err error, valid, otherValidSucceeded bool) bool {
	switch s {
	case stateUninitialized:
		if valid {
			return err == nil || sameError(err, ErrStopped) || (sameError(err, ErrAlreadyInitialized) && otherValidSucceeded)
		}
		return (err != nil && errors.Is(err, ErrInvalidDependency)) || sameError(err, ErrAlreadyInitialized) || sameError(err, ErrStopped)
	case stateInitialized, stateRunning:
		return sameError(err, ErrAlreadyInitialized) || sameError(err, ErrStopped)
	default:
		return sameError(err, ErrStopped)
	}
}

func legalRunResult(s lifecycleState, err error) bool {
	switch s {
	case stateUninitialized:
		return err == nil || sameError(err, ErrNotInitialized) || sameError(err, ErrAlreadyRunning) || sameError(err, ErrStopped)
	case stateInitialized:
		return err == nil || sameError(err, ErrAlreadyRunning) || sameError(err, ErrStopped)
	case stateRunning:
		return sameError(err, ErrAlreadyRunning) || sameError(err, ErrStopped)
	default:
		return sameError(err, ErrStopped)
	}
}

func countNil(r *[callCount]error, calls ...int) int {
	n := 0
	for _, c := range calls {
		if r[c] == nil {
			n++
		}
	}
	return n
}

// crossCallViolations applies the serial-order checks of research R-11.
func crossCallViolations(s lifecycleState, r *[callCount]error, preRun error) []string {
	var v []string
	initNil := countNil(r, callInitValidA, callInitValidB)
	if initNil > 1 || (initNil > 0 && s != stateUninitialized) {
		v = append(v, fmt.Sprintf("%d Init(valid) calls returned nil in start state %d", initNil, s))
	}
	runNil := countNil(r, callRunA, callRunB)
	if s == stateRunning && preRun != nil {
		v = append(v, fmt.Sprintf("pre-started Run returned %v, want nil", preRun))
	}
	totalRunNil := runNil
	if s == stateRunning {
		totalRunNil++
	}
	if totalRunNil > 1 {
		v = append(v, fmt.Sprintf("%d Run calls returned nil, want at most 1", totalRunNil))
	}
	if s == stateUninitialized && runNil > 0 && initNil == 0 {
		v = append(v, "a Run returned nil but no Init(valid) succeeded")
	}
	if s == stateUninitialized && initNil == 0 {
		v = append(v, neverInitializedViolations(r)...)
	}
	if (s == stateUninitialized || s == stateInitialized) && runNil == 0 {
		v = append(v, neverRunningViolations(r)...)
	}
	return v
}

// neverInitializedViolations lists results that need Initialized (or Running) to have been reached.
func neverInitializedViolations(r *[callCount]error) []string {
	var v []string
	for _, c := range []int{callInitValidA, callInitValidB, callInitInvalid} {
		if errors.Is(r[c], ErrAlreadyInitialized) {
			v = append(v, callNames[c]+" returned ErrAlreadyInitialized but Initialized was never reached")
		}
	}
	for _, c := range []int{callRunA, callRunB} {
		if r[c] == nil || errors.Is(r[c], ErrAlreadyRunning) {
			v = append(v, fmt.Sprintf("%s returned %v but Initialized was never reached", callNames[c], r[c]))
		}
	}
	return v
}

// neverRunningViolations lists results that need Running to have been reached.
func neverRunningViolations(r *[callCount]error) []string {
	var v []string
	for _, c := range []int{callRunA, callRunB} {
		if errors.Is(r[c], ErrAlreadyRunning) {
			v = append(v, callNames[c]+" returned ErrAlreadyRunning but Running was never reached")
		}
	}
	if r[callShutdownCancelled] != nil {
		v = append(v, fmt.Sprintf("Shutdown(cancelled) returned %v but Running was never reached", r[callShutdownCancelled]))
	}
	return v
}

func TestDaemonLifecycle_ConcurrentTrials(t *testing.T) {
	const trials = 1000
	pools, _, _ := testPools(t)
	invalidPools := &db.Pools{Main: pools.Main}
	states := []struct {
		name  string
		state lifecycleState
	}{
		{"Uninitialized", stateUninitialized},
		{"Initialized", stateInitialized},
		{"Running", stateRunning},
		{"Stopped", stateStopped},
	}
	for _, st := range states {
		t.Run(st.name, func(t *testing.T) {
			seed := uint64(time.Now().UnixNano())
			rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
			for trial := range trials {
				td, preRunResult := bringTo(context.Background(), t, pools, st.state)
				d := td.d
				calls := [callCount]func() error{
					callInitValidA:         func() error { return d.Init(validConfig(), pools, td.logger, noopTracer()) },
					callInitValidB:         func() error { return d.Init(validConfig(), pools, td.logger, noopTracer()) },
					callInitInvalid:        func() error { return d.Init(validConfig(), invalidPools, td.logger, noopTracer()) },
					callRunA:               func() error { return d.Run(context.Background()) },
					callRunB:               func() error { return d.Run(context.Background()) },
					callShutdownBackground: func() error { return d.Shutdown(context.Background()) },
					callShutdownCancelled:  func() error { return d.Shutdown(cancelledContext()) },
				}
				var results [callCount]error
				start := make(chan struct{})
				var wg sync.WaitGroup
				for _, c := range rng.Perm(callCount) {
					wg.Go(func() {
						<-start
						results[c] = calls[c]()
					})
				}
				close(start)
				wg.Wait()
				var preRun error
				if preRunResult != nil {
					preRun = <-preRunResult
				}

				var violations []string
				for c := range callCount {
					if !legalResult(c, st.state, results[c], &results) {
						violations = append(violations, fmt.Sprintf("%s returned illegal %v", callNames[c], results[c]))
					}
				}
				violations = append(violations, crossCallViolations(st.state, &results, preRun)...)
				if outcome := d.recordedOutcome(); !sameError(results[callShutdownBackground], outcome) {
					violations = append(violations, fmt.Sprintf("Shutdown(background) = %v, recorded outcome %v", results[callShutdownBackground], outcome))
				}
				if err := d.Init(validConfig(), pools, td.logger, noopTracer()); !errors.Is(err, ErrStopped) {
					violations = append(violations, fmt.Sprintf("follow-up Init = %v, want ErrStopped", err))
				}
				if err := d.Run(context.Background()); !errors.Is(err, ErrStopped) {
					violations = append(violations, fmt.Sprintf("follow-up Run = %v, want ErrStopped", err))
				}
				if err := d.Shutdown(cancelledContext()); err != nil {
					violations = append(violations, fmt.Sprintf("follow-up Shutdown(cancelled) = %v, want nil", err))
				}
				if len(violations) > 0 {
					t.Fatalf("seed %d, trial %d, start state %s: results %v:\n%s",
						seed, trial, st.name, results, strings.Join(violations, "\n"))
				}
			}
		})
	}
}

func TestDaemonRun_ResourceRelease(t *testing.T) {
	pools, _, _ := testPools(t)

	assertReleased := func(t *testing.T, td *testDaemon) {
		t.Helper()
		if n := td.d.liveGoroutines.Load(); n != 0 {
			t.Errorf("liveGoroutines = %d after Run returned, want 0", n)
		}
		if !td.ticker.stopped.Load() {
			t.Error("sweep ticker not stopped")
		}
	}
	assertNoDrain := func(t *testing.T, td *testDaemon) {
		t.Helper()
		if n := td.drain.calls.Load(); n != 0 {
			t.Errorf("drain timer created %d times on an idle stop, want 0", n)
		}
	}
	assertHandlerCounted := func(t *testing.T, td *testDaemon, b *blockingHandler) {
		t.Helper()
		if n := b.live.Load(); n != 1 {
			t.Errorf("liveGoroutines while the handler ran = %d, want 1", n)
		}
		if !td.drain.stopped.Load() {
			t.Error("drain timer not stopped")
		}
	}

	t.Run("idle root cancel", func(t *testing.T) {
		td := newTestDaemon(t, pools)
		ctx, cancel := context.WithCancel(t.Context())
		result := startRun(ctx, t, td)
		waitLoopRunning(t, td)
		cancel()
		if err := <-result; err != nil {
			t.Fatalf("Run() = %v", err)
		}
		assertReleased(t, td)
		assertNoDrain(t, td)
	})

	t.Run("drain within bound", func(t *testing.T) {
		td := newTestDaemon(t, pools)
		ctx, cancel := context.WithCancel(t.Context())
		b, result := startBusyRun(ctx, t, td)
		cancel()
		<-td.drain.created
		close(b.release)
		if err := <-result; err != nil {
			t.Fatalf("Run() = %v", err)
		}
		assertReleased(t, td)
		assertHandlerCounted(t, td, b)
	})

	t.Run("drain bound exceeded", func(t *testing.T) {
		td := newTestDaemon(t, pools)
		b, err := runDrainBoundExceeded(t, td)
		assertDeadlineError(t, err)
		assertReleased(t, td)
		assertHandlerCounted(t, td, b)
	})

	t.Run("idle Shutdown", func(t *testing.T) {
		td := newTestDaemon(t, pools)
		result := startRun(t.Context(), t, td)
		waitLoopRunning(t, td)
		if err := td.d.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
		if err := <-result; err != nil {
			t.Fatalf("Run() = %v", err)
		}
		assertReleased(t, td)
		assertNoDrain(t, td)
	})
}

func TestDaemonInit_NilTracerIsLastCheck(t *testing.T) {
	pools, _, _ := testPools(t)
	td := newUninitTestDaemon(t)
	err := td.d.Init(validConfig(), pools, td.logger, nil)
	if !errors.Is(err, ErrInvalidDependency) || err.Error() != "worker: invalid dependency: tracer is nil" {
		t.Fatalf("Init(nil tracer) = %v, want %q", err, "worker: invalid dependency: tracer is nil")
	}
	if got := td.state(); got != stateUninitialized {
		t.Errorf("state = %d, want Uninitialized", got)
	}
	cfg := validConfig()
	cfg.ReaperIntervalSeconds = 0
	err = td.d.Init(cfg, pools, td.logger, nil)
	if err == nil || !strings.Contains(err.Error(), "REAPER_INTERVAL_SECONDS") {
		t.Fatalf("Init(bad reaper interval, nil tracer) = %v, want the reaper error first", err)
	}
	if err := td.d.Init(nil, pools, nil, nil); err == nil || !strings.Contains(err.Error(), "configuration is nil") {
		t.Fatalf("Init(nil config, nil tracer) = %v, want the config error first", err)
	}
}
