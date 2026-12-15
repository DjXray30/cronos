// Package worker implements the Worker Daemon, which claims, executes and commits one Task at a
// time. A Daemon goes through Init, Run and Shutdown once each and cannot be restarted.
//
// During Run, a task_eligible notification or a fallback sweep tick starts a claim attempt, and
// attempts never overlap. An attempt claims at most one Eligible Task on the Main pool, then runs
// its webhook while renewing the Lease on the Heartbeat pool. The result is committed on the
// Heartbeat pool only if the Lease is still this Worker's by the Datastore's clock. Keeping
// renewals and commits on their own pool means claim traffic cannot starve them. A stop wins over
// pending events; a running attempt gets SHUTDOWN_TIMEOUT_SECONDS before its context is cancelled.
//
// Two goroutines run beside the loop. The BackoffScheduler notifies task_eligible once a second for
// each Eligible Task whose retry backoff has elapsed. The Active Reaper, every
// REAPER_INTERVAL_SECONDS, returns Claimed Tasks with lapsed Leases to Eligible and notifies
// task_eligible for each, so a dead Worker's Tasks are claimed again without waiting for a sweep.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"

	"cronos/internal/config"
	"cronos/internal/db"
	"cronos/internal/tracing"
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

// Daemon is the Worker Daemon. Its state only moves forward (Uninitialized, Initialized, Running,
// Stopped), so a stopped Daemon must be replaced, not restarted. Methods are safe for concurrent
// use. Claims use the Main pool and Lease renewals the Heartbeat pool, so claim traffic cannot
// starve renewals; the caller owns both pools and must close them. Create it with New; the zero
// value is not usable.
type Daemon struct {
	mu                sync.Mutex
	state             lifecycleState
	shutdownRequested bool
	outcome           error
	stopRequested     chan struct{}
	done              chan struct{}

	cfg    *config.Config
	pools  *db.Pools
	logger *slog.Logger
	// tracer records the claim, renewal, execution and commit spans; the DAG evaluation span takes
	// its tracer from the commit span instead. Init sets it and rejects nil.
	tracer          trace.Tracer
	sweepInterval   time.Duration
	shutdownTimeout time.Duration
	// workerIdentity is stored as worker_id on every Task this Daemon claims. Only New sets it, so
	// reading it needs no lock.
	workerIdentity string

	// wake is the loop's wake source. In production it is the listener's channel: capacity 1, so wakes
	// arriving during a handler collapse into one, and never closed. A test that replaces it before Run
	// gets no listener.
	wake           <-chan struct{}
	newSweepTicker func(time.Duration) timerSource
	newDrainTimer  func(time.Duration) timerSource
	onWake         eventHandler
	onSweep        eventHandler
	// attemptClaim runs one claim attempt for either trigger; New sets it to claimOneTask.
	// claimOnWake and claimOnSweep read it on each call, so a test that replaces it before Run
	// receives both wakes and sweeps.
	attemptClaim func(ctx context.Context, source triggerSource)
	// newHeartbeatTicker creates the ticker that paces one claimed Task's renewals. New sets a real
	// ticker, which keeps at most one missed tick; tests replace it to fire ticks by hand.
	newHeartbeatTicker func(time.Duration) timerSource
	// withRenewalBound derives the context one renewal runs under, ending after bound. New sets it to
	// context.WithTimeout; tests replace it to expire the bound without waiting. The renewal always
	// calls the returned CancelFunc before returning.
	withRenewalBound func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)
	// handleClaimedTask runs a claimed Task under the heartbeat; New sets it to executeClaimedTask.
	// ctx is cancelled on Lease loss, renewal failure or the drain bound, and the step must then
	// return promptly; its return stops the heartbeat. The bool reports whether an execution ran and
	// should be committed; test stubs return false so no commit follows.
	handleClaimedTask func(ctx context.Context, task claimedTask) (executionResult, bool)
	// withCommitBound derives one commit's context, ending after LEASE_TTL_SECONDS. New sets it to
	// context.WithTimeout; tests replace it to expire the bound without waiting. The commit always
	// calls the returned CancelFunc.
	withCommitBound func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)
	// webhooks is the sender executeClaimedTask uses. New gives it production behaviour; tests replace
	// its transport, retry-wait timer, jitter source and per-try timeout before Run, so executions
	// need no network and no wall-clock waits.
	webhooks webhookSender

	// listener feeds wake from task_eligible notifications. Run starts it only while wake is still
	// the listener's channel, so a test that replaces wake disables it. Tests replace its seams, not
	// the listener; it is nil only if a test sets it so.
	listener *listener

	// newBackoffScanTicker creates the BackoffScheduler's tick source. New sets a real ticker, which
	// keeps at most one missed tick; tests replace it to fire ticks by hand, or set it to nil before
	// Run to disable the scheduler entirely (no goroutine, ticker or scan).
	newBackoffScanTicker func(time.Duration) timerSource
	// scanBackoff runs one backoff scan under the already-bounded ctx and returns how many Tasks it
	// notified. New sets it to scanBackoffOnMainPool; tests replace or wrap it to script, block or
	// observe scans.
	scanBackoff func(ctx context.Context) (notified int64, err error)
	// withBackoffScanBound derives the context one scan runs under. New sets it to
	// context.WithTimeout; tests replace it to expire the bound on demand. The scheduler calls the
	// returned CancelFunc before logging every scan, whatever the outcome.
	withBackoffScanBound func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)

	// reaperInterval is the Active Reaper's tick period: REAPER_INTERVAL_SECONDS, converted by Init
	// with saturation. Only runActiveReaper reads it.
	reaperInterval time.Duration
	// newReaperTicker creates the Active Reaper's tick source. New sets a real ticker, which keeps
	// at most one missed tick. Tests replace it to fire ticks by hand, or set it to nil before Run
	// to disable the reaper: no goroutine, ticker or step.
	newReaperTicker func(time.Duration) timerSource
	// reapExpired runs one reap step under ctx, which the caller has already bounded, and returns
	// how many Tasks it reaped. New sets it to reapOnMainPool; tests replace or wrap it to script,
	// block or observe steps.
	reapExpired func(ctx context.Context) (reaped int64, err error)
	// withReapStepBound derives the bounded context for one reap step. New sets it to
	// context.WithTimeout; tests replace it to expire the bound on demand. runReapPass calls the
	// returned CancelFunc as soon as the step returns, whatever the outcome.
	withReapStepBound func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)

	// claimGateClosed backs the claim gate, stored inverted so the zero value means open and New
	// needs no setup. closeClaimGate sets it when the main loop observes the stop, or when Shutdown
	// stops a Daemon that never ran; nothing clears it.
	claimGateClosed atomic.Bool
	// readClaimGate is how a claim attempt reads the gate at Read A and Read B. New sets it to
	// claimGateIsOpen; tests wrap it to hold an attempt at either read while the stop is raised. If it
	// is nil, the gate is read directly, so a hand-built Daemon is still gated.
	readClaimGate func() bool

	liveGoroutines atomic.Int32
}

// New returns an Uninitialized Daemon with every test seam at its production default: the pgx
// listener feeding wake, real tickers and drain timer, context.WithTimeout for the renewal, commit,
// backoff-scan and reap-step bounds, claimOneTask for wakes and sweeps, executeClaimedTask with the
// real webhook sender, the BackoffScheduler and Active Reaper on the Main pool, and an open claim
// gate read through claimGateIsOpen. Tests replace seams after New and before Run. Its only I/O is
// reading the host name for the Worker identity (host name plus random text); Init supplies
// dependencies and Run connects.
func New() *Daemon {
	wakeSignals := make(chan struct{}, 1)
	d := &Daemon{
		stopRequested:  make(chan struct{}),
		done:           make(chan struct{}),
		workerIdentity: newWorkerIdentity(os.Hostname),
		wake:           wakeSignals,
		newSweepTicker: newStdTicker,
		newDrainTimer:  newStdTimer,

		newHeartbeatTicker: newStdTicker,
		withRenewalBound:   context.WithTimeout,
		withCommitBound:    context.WithTimeout,
		webhooks:           newWebhookSender(),

		newBackoffScanTicker: newStdTicker,
		withBackoffScanBound: context.WithTimeout,

		newReaperTicker:   newStdTicker,
		withReapStepBound: context.WithTimeout,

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
	d.attemptClaim = d.claimOneTask
	d.handleClaimedTask = d.executeClaimedTask
	d.scanBackoff = d.scanBackoffOnMainPool
	d.reapExpired = d.reapOnMainPool
	d.readClaimGate = d.claimGateIsOpen
	return d
}

// claimOnWake is the production onWake handler. It only calls attemptClaim with triggerWake, so
// attemptClaim stays the single claim-attempt entry point.
func (d *Daemon) claimOnWake(ctx context.Context) { d.attemptClaim(ctx, triggerWake) }

// claimOnSweep is the production onSweep handler. It only calls attemptClaim with triggerSweep, so
// attemptClaim stays the single claim-attempt entry point.
func (d *Daemon) claimOnSweep(ctx context.Context) { d.attemptClaim(ctx, triggerSweep) }

// claimOutcome is the result of one claim attempt, logged as the outcome attribute.
type claimOutcome string

const (
	// claimOutcomeClaimed: a Task was claimed; the log entry also carries its task_id.
	claimOutcomeClaimed claimOutcome = "claimed"
	// claimOutcomeNone: the claim succeeded but found no Eligible, due, unlocked Task.
	claimOutcomeNone claimOutcome = "none"
	// claimOutcomeFailed: any error: missing dependency, invalid input, Datastore failure or cancellation.
	claimOutcomeFailed claimOutcome = "failed"
	// claimOutcomeStopped: the claim gate was closed at Read A or Read B, so no claim statement was
	// sent and no Task changed. The Worker is stopping itself, so this is not an error: it never
	// carries a Task and writes no warning.
	claimOutcomeStopped claimOutcome = "stopped"
)

// claimOneTask is the production attemptClaim: claim at most one Task on the Main pool, log the
// attempt, execute the Task while holdClaimedTask renews its Lease on the Heartbeat pool, then, once
// the heartbeat has stopped, commit it at most once on the Heartbeat pool. Neither the claim nor the
// commit is retried. This and any replacement must:
//   - return promptly once ctx is cancelled, because Run waits for the attempt (O-1);
//   - derive any heartbeat or Task context from ctx, never the root context (O-2);
//   - start goroutines only through startGoroutine (O-3);
//   - write exactly one debug entry per attempt, with a source attribute (O-5);
//   - record exactly one task claim span per attempt, timed to the attempt's real start and end;
//   - treat wakes and sweeps the same.
//
// Only the claim entry carries the task claim span, and only for a claimed attempt; holding and
// committing continue from ctx, under the Workflow root.
func (d *Daemon) claimOneTask(ctx context.Context, source triggerSource) {
	start := time.Now()
	task, outcome, err := d.claimWithDaemonDependencies(ctx)
	end := time.Now()
	logCtx := d.recordClaimSpan(ctx, source, outcome, task, err, start, end)
	d.logClaimAttempt(logCtx, source, outcome, task.id, err)
	if outcome == claimOutcomeClaimed {
		// The Task's spans join its Workflow's trace. WorkflowParent only adds a context value, so
		// the attempt's cancellation, deadline and cause carry through unchanged.
		taskCtx := tracing.WorkflowParent(ctx, task.workflowID)
		held := d.holdClaimedTask(taskCtx, task)
		if held.executed {
			d.commitClaimedTask(taskCtx, task, held)
		}
	}
}

// claimWithDaemonDependencies claims at most one Task on the Main pool with the Worker identity and
// LEASE_TTL_SECONDS, and classifies the result as claimed, none, stopped or failed. It first
// repeats the Init checks a claim depends on (dependencies, a heartbeat interval the ticker
// accepts, a usable MAX_TASK_ATTEMPTS), so a Daemon that skipped Init can't claim a Task it would
// then mishandle. These checks do no I/O and run before the gate, so a broken Daemon reports failed
// even during shutdown instead of hiding behind stopped; once ctx has ended, ctx.Err() is joined so
// a cancellation isn't reported as an unexpected failure. The claim then runs through the claim
// gate, read via readClaimGate (or directly if that is nil), and a closed gate yields stopped.
func (d *Daemon) claimWithDaemonDependencies(ctx context.Context) (claimedTask, claimOutcome, error) {
	if err := d.missingClaimDependency(); err != nil {
		// err is already this package's ErrInvalidDependency error; JoinContextError adds only
		// ctx.Err(), so the warning keeps the dependency's fixed text.
		return claimedTask{}, claimOutcomeFailed, db.JoinContextError(ctx, err) //nolint:wrapcheck // already ours; see above
	}
	if err := heartbeatIntervalError("claim attempt: ", d.cfg.HeartbeatIntervalSeconds, d.cfg.LeaseTTLSeconds); err != nil {
		// As above: err is already our ErrInvalidDependency, so only ctx.Err() is joined.
		return claimedTask{}, claimOutcomeFailed, db.JoinContextError(ctx, err) //nolint:wrapcheck // our ErrInvalidDependency; rewrapping would change its text
	}
	if err := maxTaskAttemptsError("claim attempt: ", d.cfg.MaxTaskAttempts); err != nil {
		// As above: err is already our ErrInvalidDependency, so only ctx.Err() is joined.
		return claimedTask{}, claimOutcomeFailed, db.JoinContextError(ctx, err) //nolint:wrapcheck // our ErrInvalidDependency; rewrapping would change its text
	}
	gateOpen := d.readClaimGate
	if gateOpen == nil {
		gateOpen = d.claimGateIsOpen
	}
	gated := gatedClaimDatastore{ds: d.pools.Main, gateOpen: gateOpen}
	task, claimed, err := claimTask(ctx, gated, d.workerIdentity, d.cfg.LeaseTTLSeconds)
	switch {
	case errors.Is(err, errClaimGateClosed):
		return claimedTask{}, claimOutcomeStopped, nil
	case err != nil:
		return claimedTask{}, claimOutcomeFailed, err
	case claimed:
		return task, claimOutcomeClaimed, nil
	default:
		return claimedTask{}, claimOutcomeNone, nil
	}
}

// missingClaimDependency returns nil, or ErrInvalidDependency naming the first unset dependency in
// Init's order: config, pools, Main, Heartbeat, logger. It keeps a Daemon that skipped Init from
// dereferencing nil.
func (d *Daemon) missingClaimDependency() error {
	switch {
	case d.cfg == nil:
		return fmt.Errorf("%w: claim attempt: configuration is nil", ErrInvalidDependency)
	case d.pools == nil:
		return fmt.Errorf("%w: claim attempt: Datastore pools are nil", ErrInvalidDependency)
	case d.pools.Main == nil:
		return fmt.Errorf("%w: claim attempt: Main pool is nil", ErrInvalidDependency)
	case d.pools.Heartbeat == nil:
		return fmt.Errorf("%w: claim attempt: Heartbeat pool is nil", ErrInvalidDependency)
	case d.logger == nil:
		return fmt.Errorf("%w: claim attempt: logger is nil", ErrInvalidDependency)
	default:
		return nil
	}
}

// logClaimAttempt does nothing without a logger. Otherwise it warns, with the error redacted, about
// a failure not caused by this attempt's ctx ending (shutdown is expected), then writes the one
// debug entry with source and outcome, plus task_id for a claim. The payload and Lease token are
// never logged.
func (d *Daemon) logClaimAttempt(ctx context.Context, source triggerSource, outcome claimOutcome, taskID string, err error) {
	if d.logger == nil {
		return
	}
	ownCancellation := ctx.Err() != nil && errors.Is(err, ctx.Err())
	if outcome == claimOutcomeFailed && !ownCancellation {
		d.logger.WarnContext(ctx, "worker claim failed",
			slog.String("source", string(source)),
			slog.String("error", d.redactError(err)))
	}
	attrs := []any{slog.String("source", string(source)), slog.String("outcome", string(outcome))}
	if outcome == claimOutcomeClaimed {
		attrs = append(attrs, slog.String("task_id", taskID))
	}
	d.logger.DebugContext(ctx, "worker claim attempt", attrs...)
}

// executeClaimedTask is the production handleClaimedTask. It runs task's webhook on the
// heartbeat-derived ctx, so a lost Lease cancels it, inside one webhook execution span, and logs
// the result on that span. It returns true so claimOneTask commits the result; it writes nothing
// to the Datastore itself.
func (d *Daemon) executeClaimedTask(ctx context.Context, task claimedTask) (executionResult, bool) {
	spanCtx, span := d.startExecutionSpan(ctx, task)
	result := d.webhooks.execute(spanCtx, task, d.redactError)
	d.endExecutionSpan(span, result)
	d.logExecution(spanCtx, task, result)
	return result, true
}

// logExecution writes the single entry for one execution: debug "worker task executed" for Success
// and Cancelled, warn "worker task execution failed" for either Failure. status_code is added only
// when the result has one, and error, redacted, only when it has a reason. Of the Task it logs only
// the id, Workflow id and attempt count; the URL, headers, bodies, payload and Lease token are
// never logged.
func (d *Daemon) logExecution(ctx context.Context, task claimedTask, result executionResult) {
	attrs := []any{
		slog.String("task_id", task.id),
		slog.String("workflow_id", task.workflowID),
		slog.Int("attempt_count", task.attemptCount),
		slog.String("outcome", string(result.outcome)),
		slog.Int("tries", result.tries),
	}
	if result.statusCode != 0 {
		attrs = append(attrs, slog.Int("status_code", result.statusCode))
	}
	if result.reason != nil {
		attrs = append(attrs, slog.String("error", d.redactError(result.reason)))
	}
	switch result.outcome {
	case executionPermanentFailure, executionTransientFailure:
		d.logger.WarnContext(ctx, "worker task execution failed", attrs...)
	default:
		d.logger.DebugContext(ctx, "worker task executed", attrs...)
	}
}

// redactError returns err's text with DATABASE_URL and every form of its password masked, using
// the listener's redactor. With no config or a blank DATABASE_URL it returns the text unchanged,
// because the redactor would then take passwords from the environment. It has no ctx because the
// redactor's pgconn.ParseConfig takes none, though it may read .pgpass or pg_service.conf.
func (d *Daemon) redactError(err error) string {
	if d.cfg == nil || strings.TrimSpace(d.cfg.DatabaseURL) == "" {
		return err.Error()
	}
	return newRedactor(d.cfg.DatabaseURL)(err.Error())
}

// Init validates cfg, pools, logger and tracer, stores them with the sweep interval, reaper
// interval and drain bound derived from cfg, and moves the Daemon to Initialized. It does no
// Datastore I/O and starts nothing. The state is checked first: ErrAlreadyInitialized when
// Initialized or Running, ErrStopped when Stopped, whatever the arguments. An invalid argument
// returns a wrapped ErrInvalidDependency and leaves the Daemon Uninitialized, so Init can be
// retried.
func (d *Daemon) Init(cfg *config.Config, pools *db.Pools, logger *slog.Logger, tracer trace.Tracer) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch d.state {
	case stateInitialized, stateRunning:
		return ErrAlreadyInitialized
	case stateStopped:
		return ErrStopped
	case stateUninitialized:
	}
	if err := validateDependencies(cfg, pools, logger, tracer); err != nil {
		return err
	}
	d.cfg = cfg
	d.pools = pools
	d.logger = logger
	d.tracer = tracer
	d.sweepInterval = time.Duration(cfg.ListenFallbackSweepSeconds) * time.Second
	d.reaperInterval = heartbeatInterval(cfg.ReaperIntervalSeconds)
	d.shutdownTimeout = time.Duration(cfg.ShutdownTimeoutSeconds) * time.Second
	d.state = stateInitialized
	return nil
}

// validateDependencies returns the first failed check as an ErrInvalidDependency naming the
// dependency, in this order: config, sweep interval, shutdown timeout, pools, Main, Heartbeat,
// logger, DATABASE_URL, Lease TTL, heartbeat interval, MAX_TASK_ATTEMPTS, REAPER_INTERVAL_SECONDS,
// tracer. Append new checks so existing failures keep their order and text. Some checks repeat
// config.Load's because a Config can be built by hand: a non-positive interval panics
// time.NewTicker, and a blank DATABASE_URL lets the driver fall back to environment and
// local-socket defaults. Pools are nil-checked, not dialled.
func validateDependencies(cfg *config.Config, pools *db.Pools, logger *slog.Logger, tracer trace.Tracer) error {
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
	case cfg.LeaseTTLSeconds <= 0:
		return fmt.Errorf("%w: LEASE_TTL_SECONDS must be greater than 0 (got %d)",
			ErrInvalidDependency, cfg.LeaseTTLSeconds)
	default:
		if err := heartbeatIntervalError("", cfg.HeartbeatIntervalSeconds, cfg.LeaseTTLSeconds); err != nil {
			return err
		}
		if err := maxTaskAttemptsError("", cfg.MaxTaskAttempts); err != nil {
			return err
		}
		if cfg.ReaperIntervalSeconds <= 0 {
			return fmt.Errorf("%w: REAPER_INTERVAL_SECONDS must be greater than 0 (got %d)",
				ErrInvalidDependency, cfg.ReaperIntervalSeconds)
		}
		if tracer == nil {
			return fmt.Errorf("%w: tracer is nil", ErrInvalidDependency)
		}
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

// Shutdown stops the Daemon and waits for it to finish. While Running, the first call raises the
// stop and every call waits. ctx bounds only this caller's wait, never the drain: Shutdown returns
// Run's outcome (the same error value), or, if ctx ends first, an error wrapping ctx.Err() while
// the drain continues under Run's own bound. Before Run, it closes the claim gate, moves straight
// to Stopped and returns nil; once Stopped, it returns the recorded outcome. Neither checks ctx.
func (d *Daemon) Shutdown(ctx context.Context) error {
	d.mu.Lock()
	switch d.state {
	case stateUninitialized, stateInitialized:
		d.state = stateStopped
		d.closeClaimGate()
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

// runLoop alternates an idle wait (nextEvent) and a busy wait (awaitHandler) until the stop. An
// idle stop returns nil without a drain timer; a busy stop drains. Handlers run under
// WithoutCancel(rootCtx), so SIGTERM does not cancel them; only the drain bound or runLoop's return
// does. Each stop branch closes the claim gate first, before "worker stop signal observed" is
// logged and the drain timer starts, so a claim attempt not yet past Read B sends no claim
// statement.
//
// The listener, BackoffScheduler and Active Reaper start after "worker loop started", each on its
// own child of rootCtx. Both stop paths also cancel them without waiting: Shutdown does not cancel
// rootCtx, and a scan or reap step must not eat the drain bound or delay the listener's close.
// Deferred waits make sure all three have exited before "worker loop stopped" is logged.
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
	schedulerCtx, stopScheduler := context.WithCancel(rootCtx)
	schedulerDone := d.startBackoffScheduler(schedulerCtx)
	defer func() { stopScheduler(); <-schedulerDone }()
	reaperCtx, stopReaper := context.WithCancel(rootCtx)
	reaperDone := d.startActiveReaper(reaperCtx)
	defer func() { stopReaper(); <-reaperDone }()

	sources := eventSources{wake: d.wake, tick: ticker.C()}
	for {
		handler, ok := d.nextEvent(rootCtx, &sources)
		if !ok {
			d.closeClaimGate()
			d.logger.InfoContext(rootCtx, "worker stop signal observed")
			stopListener()
			stopScheduler()
			stopReaper()
			return nil
		}
		handlerDone := d.startGoroutine(handlerCtx, handler)
		if d.awaitHandler(rootCtx, handlerDone) {
			d.closeClaimGate()
			d.logger.InfoContext(rootCtx, "worker stop signal observed")
			stopListener()
			stopScheduler()
			stopReaper()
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

// startGoroutine runs run on a new goroutine and returns a channel closed when it returns. Event
// handlers (so the loop can still see a stop while one runs), the listener, the BackoffScheduler
// and the Active Reaper all start here. It must stay the package's only go statement
// (TestDaemon_GoroutineCreationSites enforces this) so liveGoroutines counts every goroutine. The
// counter drops before done closes, so it reads 0 once Run has returned.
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
