// Package worker implements the Worker Daemon: the Worker lifecycle (Init, Run, Shutdown) and a
// main loop that waits on a wake source, a fallback sweep ticker and a stop signal, running one
// handler at a time. Stop always wins over pending events, and shutdown waits at most
// SHUTDOWN_TIMEOUT_SECONDS for the running handler. In this slice the wake source is unwired and
// the handlers are placeholders, so the package does no Datastore I/O.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"cronos/internal/config"
	"cronos/internal/db"
)

// ErrInvalidDependency is returned by Init, wrapped with a message naming the first missing or
// invalid argument (a nil config, pool or logger, or a non-positive interval). Match it with
// errors.Is. The Daemon stays Uninitialized, so Init can be retried with corrected arguments.
var ErrInvalidDependency = errors.New("worker: invalid dependency")

// ErrAlreadyInitialized is returned by Init when the Daemon is Initialized or Running. The state is
// checked before the arguments, so this is the result whatever Init was passed, and the refused
// call changes nothing.
var ErrAlreadyInitialized = errors.New("worker: daemon already initialized")

// ErrNotInitialized is returned by Run before a successful Init. A failed Init leaves the Daemon
// Uninitialized too, so this often means Init's error was ignored. Nothing runs and the state is
// unchanged.
var ErrNotInitialized = errors.New("worker: daemon not initialized")

// ErrAlreadyRunning is returned by Run while another Run is active, including during its drain.
// The active Run is unaffected; use Shutdown, not a second Run, to stop it.
var ErrAlreadyRunning = errors.New("worker: daemon already running")

// ErrStopped is returned by Init and Run once the Daemon is Stopped, whatever their arguments
// (Shutdown returns the recorded outcome instead). A Daemon is single-use: it stops when Run
// returns or when Shutdown is called before Run, and cannot be restarted. Build a new one with New.
var ErrStopped = errors.New("worker: daemon stopped")

// ErrShutdownDeadlineExceeded is returned by Run, and by every Shutdown that sees the finished
// stop, when a handler was still running after SHUTDOWN_TIMEOUT_SECONDS and had to be cancelled.
// The error also wraps context.DeadlineExceeded. Check for this sentinel rather than the context
// error: a Shutdown whose own ctx deadline expired matches context.DeadlineExceeded but never this.
var ErrShutdownDeadlineExceeded = errors.New("worker: shutdown deadline exceeded")

type lifecycleState int

const (
	stateUninitialized lifecycleState = iota
	stateInitialized
	stateRunning
	stateStopped
)

// eventHandler handles one wake or sweep event. Its ctx is not cancelled by SIGINT/SIGTERM (root
// cancellation), only when the drain bound expires, so in-flight work can finish. Handlers must
// return promptly once ctx is cancelled: Run waits for them, so one that ignores cancellation keeps
// Run from returning. Later slices must use this ctx, never the root context, as the heartbeat
// parentCtx of TDD §9.
type eventHandler func(ctx context.Context)

// timerSource is the part of a ticker or timer the loop uses, so tests can inject fakes and fire
// them by hand. It has no Reset, so the drain bound cannot be restarted.
type timerSource interface {
	C() <-chan time.Time
	Stop()
}

type stdTicker struct{ t *time.Ticker }

func (s stdTicker) C() <-chan time.Time { return s.t.C }
func (s stdTicker) Stop()               { s.t.Stop() }

type stdTimer struct{ t *time.Timer }

func (s stdTimer) C() <-chan time.Time { return s.t.C }
func (s stdTimer) Stop()               { s.t.Stop() }

func newStdTicker(d time.Duration) timerSource { return stdTicker{t: time.NewTicker(d)} }
func newStdTimer(d time.Duration) timerSource  { return stdTimer{t: time.NewTimer(d)} }

// eventSources is the loop's own copy of the wake and tick channels. A closed channel is always
// ready and would spin the loop, so nextEvent sets it to nil here instead: a nil channel is never
// ready, which drops its select case. The Daemon's fields are left unchanged.
type eventSources struct {
	wake <-chan struct{}
	tick <-chan time.Time
}

// Daemon is the Worker Daemon. It moves once through Uninitialized, Initialized, Running and
// Stopped, and cannot be restarted. Its methods are safe for concurrent use: one mutex serialises
// them, so concurrent calls behave as some serial order. It holds the Datastore pools but never
// uses or closes them. The zero value is not usable; construct a Daemon with New.
type Daemon struct {
	mu                sync.Mutex
	state             lifecycleState
	shutdownRequested bool
	outcome           error
	stopRequested     chan struct{}
	done              chan struct{}

	cfg             *config.Config
	pools           *db.Pools
	logger          *slog.Logger
	sweepInterval   time.Duration
	shutdownTimeout time.Duration

	// wake will carry wake-ups from the future LISTEN task_eligible listener. It is nil in
	// production, and a nil channel is never ready, so its select case never fires. Tests assign
	// their own channel before Init.
	wake           <-chan struct{}
	newSweepTicker func(time.Duration) timerSource
	newDrainTimer  func(time.Duration) timerSource
	onWake         eventHandler
	onSweep        eventHandler

	liveGoroutines atomic.Int32
}

// New returns an Uninitialized Daemon with production placeholders: no wake source, a real sweep
// ticker and drain timer, and handlers that only log at debug level. Dependencies are supplied and
// validated by Init.
func New() *Daemon {
	d := &Daemon{
		stopRequested:  make(chan struct{}),
		done:           make(chan struct{}),
		newSweepTicker: newStdTicker,
		newDrainTimer:  newStdTimer,
	}
	d.onWake = d.placeholderWake
	d.onSweep = d.placeholderSweep
	return d
}

func (d *Daemon) placeholderWake(ctx context.Context) {
	d.logger.DebugContext(ctx, "worker placeholder handler", "source", "wake")
}

func (d *Daemon) placeholderSweep(ctx context.Context) {
	d.logger.DebugContext(ctx, "worker placeholder handler", "source", "sweep")
}

// Init validates cfg, pools and logger, stores them along with the sweep interval and drain bound
// derived from cfg, and moves the Daemon to Initialized. It does no Datastore I/O and starts
// nothing. The state is checked first: ErrAlreadyInitialized when Initialized or Running,
// ErrStopped when Stopped, whatever the arguments. An invalid argument returns a wrapped
// ErrInvalidDependency and leaves the Daemon Uninitialized, so Init can be retried.
func (d *Daemon) Init(cfg *config.Config, pools *db.Pools, logger *slog.Logger) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch d.state {
	case stateInitialized, stateRunning:
		return ErrAlreadyInitialized
	case stateStopped:
		return ErrStopped
	case stateUninitialized:
	}
	if err := validateDependencies(cfg, pools, logger); err != nil {
		return err
	}
	d.cfg = cfg
	d.pools = pools
	d.logger = logger
	d.sweepInterval = time.Duration(cfg.ListenFallbackSweepSeconds) * time.Second
	d.shutdownTimeout = time.Duration(cfg.ShutdownTimeoutSeconds) * time.Second
	d.state = stateInitialized
	return nil
}

// validateDependencies returns the first failed check, wrapped in ErrInvalidDependency and naming
// the dependency, in a fixed order: config, sweep interval, shutdown timeout, pools, Main,
// Heartbeat, logger. The intervals are rechecked although config.Load validates them, because a
// Config can be built elsewhere and time.NewTicker panics on a non-positive interval. Pools are
// only nil-checked, never pinged.
func validateDependencies(cfg *config.Config, pools *db.Pools, logger *slog.Logger) error {
	switch {
	case cfg == nil:
		return fmt.Errorf("%w: configuration is nil", ErrInvalidDependency)
	case cfg.ListenFallbackSweepSeconds <= 0:
		return fmt.Errorf("%w: LISTEN_FALLBACK_SWEEP_SECONDS must be greater than 0 (got %d)",
			ErrInvalidDependency, cfg.ListenFallbackSweepSeconds)
	case cfg.ShutdownTimeoutSeconds <= 0:
		return fmt.Errorf("%w: SHUTDOWN_TIMEOUT_SECONDS must be greater than 0 (got %d)",
			ErrInvalidDependency, cfg.ShutdownTimeoutSeconds)
	case pools == nil:
		return fmt.Errorf("%w: Datastore pools are nil", ErrInvalidDependency)
	case pools.Main == nil:
		return fmt.Errorf("%w: Main pool is nil", ErrInvalidDependency)
	case pools.Heartbeat == nil:
		return fmt.Errorf("%w: Heartbeat pool is nil", ErrInvalidDependency)
	case logger == nil:
		return fmt.Errorf("%w: logger is nil", ErrInvalidDependency)
	default:
		return nil
	}
}

// Run runs the main loop and blocks until the stop sequence completes. The stop signal is ctx
// cancellation or the first Shutdown; it stops new dispatch but does not cancel a running handler.
// If no handler is running at stop, or it returns within SHUTDOWN_TIMEOUT_SECONDS, Run returns nil.
// Otherwise Run cancels the handler's context, waits for it, and returns an error matching both
// ErrShutdownDeadlineExceeded and context.DeadlineExceeded. The outcome is recorded in the same
// step that enters Stopped, so Shutdown never sees Stopped without it. Outside Initialized, Run
// returns ErrNotInitialized, ErrAlreadyRunning or ErrStopped at once.
func (d *Daemon) Run(ctx context.Context) error {
	d.mu.Lock()
	switch d.state {
	case stateUninitialized:
		d.mu.Unlock()
		return ErrNotInitialized
	case stateRunning:
		d.mu.Unlock()
		return ErrAlreadyRunning
	case stateStopped:
		d.mu.Unlock()
		return ErrStopped
	case stateInitialized:
	}
	d.state = stateRunning
	d.mu.Unlock()

	err := d.runLoop(ctx)

	d.mu.Lock()
	d.outcome = err
	d.state = stateStopped
	close(d.done)
	d.mu.Unlock()
	return err
}

// Shutdown stops the Daemon and waits for the stop to finish. While Running, the first call raises
// the stop signal and later calls only wait. ctx bounds this caller's wait, never the drain: it
// returns Run's outcome (the same error value), or, if ctx ends first, an error wrapping ctx.Err()
// while the stop continues under Run's own bound. Before Run it moves the Daemon straight to
// Stopped and returns nil; once Stopped it returns the recorded outcome. Both ignore an expired ctx.
func (d *Daemon) Shutdown(ctx context.Context) error {
	d.mu.Lock()
	switch d.state {
	case stateUninitialized, stateInitialized:
		d.state = stateStopped
		close(d.done)
		d.mu.Unlock()
		return nil
	case stateStopped:
		outcome := d.outcome
		d.mu.Unlock()
		return outcome
	case stateRunning:
	}
	if !d.shutdownRequested {
		close(d.stopRequested)
		d.shutdownRequested = true
	}
	d.mu.Unlock()
	return d.awaitStop(ctx)
}

// awaitStop waits for Run to finish or ctx to end. If both are ready, select may pick ctx, so done
// is checked again: a finished stop always yields the recorded outcome, never a context error. The
// context error wraps ctx.Err() and matches none of the package sentinels.
func (d *Daemon) awaitStop(ctx context.Context) error {
	select {
	case <-d.done:
		return d.recordedOutcome()
	case <-ctx.Done():
		select {
		case <-d.done:
			return d.recordedOutcome()
		default:
			return fmt.Errorf("worker: shutdown wait ended before the daemon stopped: %w", ctx.Err())
		}
	}
}

func (d *Daemon) recordedOutcome() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.outcome
}

// runLoop alternates an idle wait (nextEvent) and a busy wait (awaitHandler) until the stop
// signal. A stop while idle returns nil without creating a drain timer; a stop while a handler runs
// goes to drain. The handler context is built on context.WithoutCancel(rootCtx), so root
// cancellation never reaches handlers (and no propagation goroutine is started); it is cancelled
// only by drain or when runLoop returns. Deferred calls stop the ticker and release it on every path.
func (d *Daemon) runLoop(rootCtx context.Context) error {
	ticker := d.newSweepTicker(d.sweepInterval)
	defer ticker.Stop()
	handlerCtx, cancelHandler := context.WithCancel(context.WithoutCancel(rootCtx))
	defer cancelHandler()

	d.logger.InfoContext(rootCtx, "worker loop started",
		slog.Duration("sweep_interval", d.sweepInterval),
		slog.Duration("shutdown_timeout", d.shutdownTimeout))
	defer d.logger.InfoContext(rootCtx, "worker loop stopped")

	sources := eventSources{wake: d.wake, tick: ticker.C()}
	for {
		handler, ok := d.nextEvent(rootCtx, &sources)
		if !ok {
			d.logger.InfoContext(rootCtx, "worker stop signal observed")
			return nil
		}
		handlerDone := d.startHandler(handlerCtx, handler)
		if d.awaitHandler(rootCtx, handlerDone) {
			d.logger.InfoContext(rootCtx, "worker stop signal observed")
			return d.drain(handlerDone, cancelHandler)
		}
	}
}

// stopObserved reports, without blocking, whether the stop signal is raised: rootCtx cancelled or
// Shutdown requested. select picks at random among ready cases, so the loop calls this after
// receiving an event to make sure stop wins. Both signals are one-way, so true stays true.
func (d *Daemon) stopObserved(rootCtx context.Context) bool {
	select {
	case <-rootCtx.Done():
		return true
	case <-d.stopRequested:
		return true
	default:
		return false
	}
}

// nextEvent waits while idle for a wake or sweep event and returns its handler, or false once stop
// is observed. Stop is checked before the select and again after a receive, and an event received
// while stop is ready is dropped. A closed source is logged once and set to nil in sources; the
// wait continues on what remains, so if both close only stop can end it.
func (d *Daemon) nextEvent(rootCtx context.Context, sources *eventSources) (eventHandler, bool) {
	if d.stopObserved(rootCtx) {
		return nil, false
	}
	for {
		var handler eventHandler
		select {
		case <-rootCtx.Done():
			return nil, false
		case <-d.stopRequested:
			return nil, false
		case _, ok := <-sources.wake:
			if !ok {
				d.logger.WarnContext(rootCtx, "worker wake source closed")
				sources.wake = nil
				continue
			}
			handler = d.onWake
		case _, ok := <-sources.tick:
			if !ok {
				d.logger.WarnContext(rootCtx, "worker sweep tick source closed")
				sources.tick = nil
				continue
			}
			handler = d.onSweep
		}
		if d.stopObserved(rootCtx) {
			return nil, false
		}
		return handler, true
	}
}

// startHandler runs h on a new goroutine, so the loop can still see stop while h runs, and returns
// a channel closed when h returns. This is the Daemon's only go statement, enforced by
// TestDaemon_GoroutineCreationSites; start any new goroutine here or under the same counter.
// Defers run last-in first-out, so liveGoroutines is decremented before done closes and is 0
// whenever Run has returned.
func (d *Daemon) startHandler(ctx context.Context, h eventHandler) <-chan struct{} {
	done := make(chan struct{})
	d.liveGoroutines.Add(1)
	go func() {
		defer close(done)
		defer d.liveGoroutines.Add(-1)
		h(ctx)
	}()
	return done
}

// awaitHandler waits for the running handler and reports true if the stop signal comes first, so
// the drain bound starts at the signal rather than after the handler. Wake and tick are not
// selected here, which keeps it to one handler at a time; pending events wait (the ticker buffers
// at most one).
func (d *Daemon) awaitHandler(rootCtx context.Context, done <-chan struct{}) (stopped bool) {
	select {
	case <-done:
		return false
	case <-rootCtx.Done():
		return true
	case <-d.stopRequested:
		return true
	}
}

// drain gives the running handler at most shutdownTimeout to return, and returns nil if it does.
// If the timer fires first, it cancels the handler context, waits for the handler, logs at error
// level and returns the deadline error. Neither stop signal is selected, so a second one cannot
// restart or extend the bound. A handler that ignores cancellation blocks drain, and so Run,
// indefinitely.
func (d *Daemon) drain(done <-chan struct{}, cancelHandler context.CancelFunc) error {
	timer := d.newDrainTimer(d.shutdownTimeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-timer.C():
		cancelHandler()
		<-done
		d.logger.Error("worker shutdown deadline exceeded", slog.Duration("shutdown_timeout", d.shutdownTimeout))
		return fmt.Errorf("%w after SHUTDOWN_TIMEOUT_SECONDS (%s): %w",
			ErrShutdownDeadlineExceeded, d.shutdownTimeout, context.DeadlineExceeded)
	}
}
