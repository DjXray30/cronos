// Package worker implements the Worker Daemon. A Daemon goes through Init, Run and Shutdown once
// and cannot be restarted. Run handles one claim attempt at a time, started by either a wake from
// the task_eligible LISTEN listener (which runs only during Run) or a fallback sweep tick; both go
// through the same entry point. A stop signal beats any pending event, and an attempt already
// running gets at most SHUTDOWN_TIMEOUT_SECONDS before its context is cancelled. Claiming is still
// a placeholder, so the listener's connection is the only Datastore I/O; the pools are held but
// unused.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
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

// eventHandler handles one wake or sweep event. Root cancellation (SIGINT/SIGTERM) does not cancel
// its ctx; only the drain bound expiring does, so in-flight work can finish. Run waits for the
// handler, so it must return promptly once ctx is cancelled. Later slices must use this ctx, never
// the root context, as the heartbeat parentCtx (TDD §9). The production handlers are claimOnWake
// and claimOnSweep.
type eventHandler func(ctx context.Context)

// triggerSource records which event, wake or sweep, started a claim attempt. It is for logging and
// diagnosis only; no behaviour may depend on it.
type triggerSource string

const (
	// triggerWake marks an attempt started by the wake source: in production, a task_eligible
	// notification or the wake the listener sends each time it (re)subscribes. Pending wakes
	// coalesce, so one attempt can cover several.
	triggerWake triggerSource = "wake"
	// triggerSweep marks an attempt started by the fallback sweep tick, which fires every
	// LISTEN_FALLBACK_SWEEP_SECONDS whether or not notifications arrive.
	triggerSweep triggerSource = "sweep"
)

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

	// wake is the loop's wake source. In production it is the listener's channel: capacity 1, so wakes
	// arriving during a handler collapse into one, and never closed. A test that replaces it before Run
	// gets no listener.
	wake           <-chan struct{}
	newSweepTicker func(time.Duration) timerSource
	newDrainTimer  func(time.Duration) timerSource
	onWake         eventHandler
	onSweep        eventHandler
	// attemptClaim is the single claim-attempt entry point for wakes and sweeps.
	// claimOnWake and claimOnSweep read it at call time, so a test that replaces it before Run sees
	// both triggers. New sets it to placeholderClaimAttempt; S-15 replaces that.
	attemptClaim func(ctx context.Context, source triggerSource)

	// listener feeds wake from task_eligible notifications. Run starts it only while wake is still
	// the listener's channel, so a test that replaces wake disables it. Tests replace its seams, not
	// the listener; it is nil only if a test sets it so.
	listener *listener

	liveGoroutines atomic.Int32
}

// New returns an Uninitialized Daemon with production wiring: a wake channel shared with the
// listener, a real sweep ticker and drain timer, a pgx listener with math/rand reconnect jitter,
// and wake and sweep handlers that both run the placeholder claim attempt. It does no I/O; Init
// supplies the dependencies, and nothing connects until Run.
func New() *Daemon {
	wakeSignals := make(chan struct{}, 1)
	d := &Daemon{
		stopRequested:  make(chan struct{}),
		done:           make(chan struct{}),
		wake:           wakeSignals,
		newSweepTicker: newStdTicker,
		newDrainTimer:  newStdTimer,
		listener: &listener{
			wake:          wakeSignals,
			connect:       connectPgxListener,
			newRetryTimer: newStdTimer,
			// The #nosec below is a precaution: G404 flags calls into math/rand, and this only stores the
			// function, so golangci-lint's gosec reports nothing. It stays until CI's standalone gosec shows
			// the same. #nosec rather than //nolint because both tools honour it.
			randInt64N: rand.Int64N, // #nosec G404 -- reconnect jitter only; not security-sensitive
		},
	}
	d.onWake = d.claimOnWake
	d.onSweep = d.claimOnSweep
	d.attemptClaim = d.placeholderClaimAttempt
	return d
}

// claimOnWake is the production onWake handler. It only calls attemptClaim with triggerWake, so
// attemptClaim stays the single claim-attempt entry point.
func (d *Daemon) claimOnWake(ctx context.Context) { d.attemptClaim(ctx, triggerWake) }

// claimOnSweep is the production onSweep handler. It only calls attemptClaim with triggerSweep, so
// attemptClaim stays the single claim-attempt entry point.
func (d *Daemon) claimOnSweep(ctx context.Context) { d.attemptClaim(ctx, triggerSweep) }

// placeholderClaimAttempt is the production attemptClaim until S-15. It writes one debug entry
// naming source and does no Task, Lease or Datastore work, leaving d.pools untouched.
// It and its S-15 replacement must:
//   - return promptly once ctx is cancelled, because Run waits for the attempt (O-1);
//   - use ctx, never the root context, as the parent of any heartbeat or Task context (O-2);
//   - start goroutines only through startGoroutine (O-3);
//   - write exactly one debug entry per attempt with a source attribute; S-15 may add others (O-5);
//   - behave the same whatever source is.
func (d *Daemon) placeholderClaimAttempt(ctx context.Context, source triggerSource) {
	d.logger.DebugContext(ctx, "worker placeholder handler", "source", string(source))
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
// the dependency, in this fixed order: config, sweep interval, shutdown timeout, pools, Main,
// Heartbeat, logger, DATABASE_URL. New checks go last so existing failures keep their order and
// message. Values config.Load already validates are rechecked because a Config can be built
// directly: time.NewTicker panics on a non-positive interval, and a blank DATABASE_URL (trimmed,
// as config.Load does) would let the driver fall back to environment and local-socket defaults.
// Nothing is dialled; pools are only nil-checked.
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
	case strings.TrimSpace(cfg.DatabaseURL) == "":
		return fmt.Errorf("%w: DATABASE_URL is empty", ErrInvalidDependency)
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

// runLoop alternates an idle wait (nextEvent) and a busy wait (awaitHandler) until stop. An idle
// stop returns nil without creating a drain timer; a busy stop drains. Handlers get a context built
// on WithoutCancel(rootCtx), so SIGTERM does not cancel them; only the drain bound or runLoop's
// return does.
//
// The listener starts after "worker loop started" on a child of rootCtx, so root cancellation
// reaches it directly; a Shutdown reaches it once the loop observes the stop and calls
// stopListener. On a busy stop it is stopped before the drain, so it closes its connection while
// the handler runs and its close does not eat into the drain bound. The last-registered defer
// stops and awaits it, so it has exited before "worker loop stopped" is logged and Run returns.
func (d *Daemon) runLoop(rootCtx context.Context) error {
	ticker := d.newSweepTicker(d.sweepInterval)
	defer ticker.Stop()
	handlerCtx, cancelHandler := context.WithCancel(context.WithoutCancel(rootCtx))
	defer cancelHandler()

	d.logger.InfoContext(rootCtx, "worker loop started",
		slog.Duration("sweep_interval", d.sweepInterval),
		slog.Duration("shutdown_timeout", d.shutdownTimeout))
	defer d.logger.InfoContext(rootCtx, "worker loop stopped")
	listenCtx, stopListener := context.WithCancel(rootCtx)
	listenerDone := d.startListener(listenCtx)
	defer func() { stopListener(); <-listenerDone }()

	sources := eventSources{wake: d.wake, tick: ticker.C()}
	for {
		handler, ok := d.nextEvent(rootCtx, &sources)
		if !ok {
			d.logger.InfoContext(rootCtx, "worker stop signal observed")
			return nil
		}
		handlerDone := d.startGoroutine(handlerCtx, handler)
		if d.awaitHandler(rootCtx, handlerDone) {
			d.logger.InfoContext(rootCtx, "worker stop signal observed")
			stopListener()
			return d.drain(handlerDone, cancelHandler)
		}
	}
}

// listenerOwnsWakeSource reports whether d.wake is still the listener's channel (a channel compares
// equal to its receive-only view). Replacing d.wake is the off switch: tests that inject their own
// wake channel get no listener dials or log entries, with no extra flag.
func (d *Daemon) listenerOwnsWakeSource() bool {
	return d.listener != nil && d.wake == d.listener.wake
}

// startListener runs the listener under ctx through startGoroutine, so liveGoroutines counts it,
// and returns a channel closed when it exits. If the listener is disabled or the stop is already
// raised, it starts nothing (no connection attempt, no log entry) and returns a closed channel, so
// runLoop can always wait on the result.
func (d *Daemon) startListener(ctx context.Context) <-chan struct{} {
	if !d.listenerOwnsWakeSource() || d.stopObserved(ctx) {
		done := make(chan struct{})
		close(done)
		return done
	}
	return d.startGoroutine(ctx, d.runListener)
}

// runListener runs the listener with Init's DATABASE_URL and logger until ctx is cancelled, giving
// listener.run the shape startGoroutine expects.
func (d *Daemon) runListener(ctx context.Context) {
	d.listener.run(ctx, d.cfg.DatabaseURL, d.logger)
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

// startGoroutine runs run on a new goroutine and returns a channel closed when it returns. It
// starts the event handlers (so the loop can still see the stop while one runs) and the listener.
// It is the package's only go statement, enforced by TestDaemon_GoroutineCreationSites, so
// liveGoroutines counts every goroutine; start new ones here. The counter drops before done
// closes, so it reads 0 once Run has returned.
func (d *Daemon) startGoroutine(ctx context.Context, run func(context.Context)) <-chan struct{} {
	done := make(chan struct{})
	d.liveGoroutines.Add(1)
	go func() {
		defer close(done)
		defer d.liveGoroutines.Add(-1)
		run(ctx)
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
