// BackoffScheduler (S-19). A retried Task stays Eligible with a future next_eligible_at, and nothing
// announces the moment that time passes, so without this it would wait for the next fallback sweep.
// Once a second while Run is active, one scan on the Main pool sends task_eligible for every Eligible
// Task that has fallen due, and a listening Worker claims it as usual. The scan writes no row and
// claims nothing.

package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"cronos/internal/db"
)

const (
	// backoffScanInterval is the fixed scan period, so a due retry is noticed within about this
	// long. The first scan runs one interval after the scheduler starts.
	backoffScanInterval = time.Second
	// backoffScanBound caps one scan so a hung connection cannot stall the scheduler, while leaving
	// headroom over the interval for a busy Main pool. A scan that hits it sends nothing and counts
	// as a failure.
	backoffScanBound = 5 * time.Second
)

// backoffResumptionStatement selects every due Eligible Task and notifies task_eligible for each.
// The trailing next_eligible_at IS NOT NULL changes no result (NULL <= NOW() is never true), but a
// test pins the statement's exact text, so keep it. SKIP LOCKED keeps scans and claims from waiting
// on each other. The statement runs alone in an implicit transaction, so its notifications are sent
// only if it commits: a cancelled or timed-out scan sends none. It writes no row.
const backoffResumptionStatement = `WITH backoff_ready AS (
    SELECT id FROM tasks
    WHERE state = 'Eligible'
      AND next_eligible_at <= NOW()
      AND next_eligible_at IS NOT NULL
    FOR UPDATE SKIP LOCKED
)
SELECT pg_notify('task_eligible', id::text) FROM backoff_ready`

// errInvalidBackoffScanInput is wrapped when scanBackoffResumption gets a nil handle; match it with
// errors.Is. Init already rejects a nil Main pool, so this only guards direct callers.
var errInvalidBackoffScanInput = errors.New("worker: backoff scan: invalid input")

// backoffScanDatastore is the one method the scan needs. *sql.DB satisfies it in production, and
// *sql.Conn and *sql.Tx do too, so an integration test can run the scan inside its own transaction
// to check lock behaviour.
type backoffScanDatastore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// scanBackoffResumption runs backoffResumptionStatement once on ds and returns how many Tasks it
// notified. RowsAffected gives that count because the driver reports the SELECT's row count, one row
// per pg_notify call. Before touching ds it rejects a nil ds, then an already-ended ctx, in that
// order. As in validateClaimInput, a typed-nil *sql.DB is not caught. Errors keep their cause, and
// ctx.Err() once ctx has ended, for errors.Is.
func scanBackoffResumption(ctx context.Context, ds backoffScanDatastore) (notified int64, err error) {
	if ds == nil {
		return 0, fmt.Errorf("%w: Datastore handle is nil", errInvalidBackoffScanInput)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, fmt.Errorf("worker: backoff scan: %w", ctxErr)
	}
	res, err := ds.ExecContext(ctx, backoffResumptionStatement)
	if err != nil {
		return 0, wrapBackoffScanError(ctx, "statement", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, wrapBackoffScanError(ctx, "rows affected", err)
	}
	return n, nil
}

// wrapBackoffScanError prefixes err with the scan's call site and step. Once ctx has ended it also
// joins ctx.Err(), because a driver may report a cancelled query with an error that does not wrap
// it; that keeps a bound timeout or stop matchable with errors.Is.
func wrapBackoffScanError(ctx context.Context, step string, err error) error {
	return fmt.Errorf("worker: backoff scan: %s: %w", step, db.JoinContextError(ctx, err))
}

// backoffScanClass is the outcome of one finished scan. It alone decides the log entries
// and the consecutive-failure count. Values start at 1 so the zero value is never a valid class.
type backoffScanClass int

const (
	// backoffScanStopped: the scheduler context had ended when the scan returned, whatever the scan
	// returned. Nothing is logged and the failure count is unchanged, so shutdown never looks like a
	// failure.
	backoffScanStopped backoffScanClass = iota + 1
	// backoffScanFailed: the scheduler is live and the scan returned an error, including a timeout of
	// its own bound and a nil-handle rejection.
	backoffScanFailed
	// backoffScanSucceeded: the scheduler is live and the scan returned no error, even if it notified
	// no Task.
	backoffScanSucceeded
)

// classifyBackoffScan returns the scan's class, checking the scheduler context before err. Pass the
// scheduler context, not the scan's bounded one: otherwise a bound timeout would read as a stop and
// go unlogged.
func classifyBackoffScan(schedulerCtx context.Context, err error) backoffScanClass {
	switch {
	case schedulerCtx.Err() != nil:
		return backoffScanStopped
	case err != nil:
		return backoffScanFailed
	default:
		return backoffScanSucceeded
	}
}

// logBackoffScan writes the entries for one scan and returns the new consecutive-failure count.
// Stopped writes nothing and keeps the count. Failed increments it, warns only on the first failure
// of a run and logs later ones at debug with the incremented count, so an outage does not warn every
// second. Succeeded logs one info entry if it ends a failure run, a debug entry if it notified any
// Task, and resets the count to 0; a healthy idle scan logs nothing. Errors are redacted.
func (d *Daemon) logBackoffScan(schedulerCtx context.Context, failures int, notified int64, err error) (failuresAfter int) {
	switch classifyBackoffScan(schedulerCtx, err) {
	case backoffScanStopped:
		return failures
	case backoffScanFailed:
		failures++
		if failures == 1 {
			d.logger.WarnContext(schedulerCtx, "worker backoff scan failed",
				slog.String("error", d.redactError(err)))
		} else {
			d.logger.DebugContext(schedulerCtx, "worker backoff scan failed",
				slog.String("error", d.redactError(err)),
				slog.Int("consecutive_failures", failures))
		}
		return failures
	case backoffScanSucceeded:
	}
	if failures >= 1 {
		d.logger.InfoContext(schedulerCtx, "worker backoff scan recovered", slog.Int("consecutive_failures", failures))
	}
	if notified >= 1 {
		d.logger.DebugContext(schedulerCtx, "worker backoff scan", slog.Int64("notified", notified))
	}
	return 0
}

// scanBackoffOnMainPool is the production scanBackoff. It uses the Main pool only, never the
// Heartbeat pool, which is kept free for Lease renewals and commits, or the listener's connection.
// Main is non-nil because Run requires a successful Init, which rejects a nil Main pool.
func (d *Daemon) scanBackoffOnMainPool(ctx context.Context) (notified int64, err error) {
	return scanBackoffResumption(ctx, d.pools.Main)
}

// startBackoffScheduler runs the scheduler through startGoroutine, so liveGoroutines counts it, and
// returns a channel closed when it exits. If the scheduler is disabled (newBackoffScanTicker is nil)
// or the stop is already raised, it starts nothing and returns an already-closed channel, so runLoop
// can wait on the result unconditionally.
func (d *Daemon) startBackoffScheduler(ctx context.Context) <-chan struct{} {
	if d.newBackoffScanTicker == nil || d.stopObserved(ctx) {
		done := make(chan struct{})
		close(done)
		return done
	}
	return d.startGoroutine(ctx, d.runBackoffScheduler)
}

// runBackoffScheduler runs one scan per tick until ctx ends, Shutdown is requested or the tick
// source closes. Scans run on this goroutine, so they never overlap, and the ticker holds at most one
// missed tick. It watches stopRequested because Shutdown raises it before runLoop cancels ctx, and
// rechecks stopObserved after each tick because select picks randomly among ready cases, so no scan
// starts once a stop is visible. A closed tick source (tests only) warns once, unless already
// stopping, and ends only the scheduler. A failed scan just waits for the next tick.
func (d *Daemon) runBackoffScheduler(ctx context.Context) {
	if d.stopObserved(ctx) {
		return
	}
	ticker := d.newBackoffScanTicker(backoffScanInterval)
	defer ticker.Stop()
	failures := 0
	for {
		if d.stopObserved(ctx) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-d.stopRequested:
			return
		case _, ok := <-ticker.C():
			if !ok {
				if d.stopObserved(ctx) {
					return
				}
				d.logger.WarnContext(ctx, "worker backoff scheduler tick source closed")
				return
			}
		}
		if d.stopObserved(ctx) {
			return
		}
		failures = d.runBackoffScan(ctx, failures)
	}
}

// runBackoffScan runs one scan bounded by backoffScanBound and ctx, releases the bound as soon as the
// scan returns, and returns logBackoffScan's failure count. Logging gets ctx, not the bounded
// context, so a bound timeout counts as a failure rather than a stop.
func (d *Daemon) runBackoffScan(ctx context.Context, failures int) (failuresAfter int) {
	scanCtx, release := d.withBackoffScanBound(ctx, backoffScanBound)
	notified, err := d.scanBackoff(scanCtx)
	release()
	return d.logBackoffScan(ctx, failures, notified, err)
}
