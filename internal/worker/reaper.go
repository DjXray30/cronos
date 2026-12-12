// Active Reaper: the only mechanism that enforces Lease expiry. A Worker that crashes, stalls or is
// partitioned leaves its Task Claimed. Every REAPER_INTERVAL_SECONDS while Run is active, one reap
// pass on the Main pool returns each Claimed Task whose Lease has lapsed by the Datastore's clock
// to Eligible and notifies task_eligible for it, so a listening Worker claims it again without
// waiting for the fallback sweep. Every Worker runs a reaper; SKIP LOCKED keeps two from reaping
// the same Task.

package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	// reapStepLimit is the most Tasks one reap step changes and must equal the statement's LIMIT. A
	// step that reaps exactly this many may have left more behind, so the pass runs another at
	// once.
	reapStepLimit = 1000
	// reapStepBound caps one reap step so a hung connection cannot stall the reaper. A step that
	// hits it commits and notifies nothing, and its pass counts as failed.
	reapStepBound = 5 * time.Second
)

// expiryEnforcementStatement is TDD §4's Expiry Enforcement query with the one change needed to run
// it; a test pins its text apart from whitespace. TDD §4 notifies in a second statement that reads
// expired_tasks, which PostgreSQL rejects because a WITH name is visible only within its own
// statement, so the UPDATE became a second WITH item and pg_notify reads the ids it returns.
// Running alone in an implicit transaction, the statement commits row changes and notifications
// together or not at all.
const expiryEnforcementStatement = `WITH expired_tasks AS (
    SELECT id FROM tasks
    WHERE state = 'Claimed' AND expires_at < NOW()
    ORDER BY expires_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1000
),
reaped_tasks AS (
    UPDATE tasks
    SET state = 'Eligible',
        lease_token = NULL,
        worker_id = NULL
    WHERE id IN (SELECT id FROM expired_tasks)
    RETURNING id
)
SELECT pg_notify('task_eligible', id::text) FROM reaped_tasks`

// errInvalidReapInput is wrapped when reapExpiredLeases gets a nil handle; match it with errors.Is.
// Init already rejects a nil Main pool, so only direct callers such as tests can hit it.
var errInvalidReapInput = errors.New("worker: reap step: invalid input")

// reapDatastore is the one method a reap step needs. *sql.DB satisfies it in production, and
// *sql.Conn and *sql.Tx do too, so an integration test can run a step inside its own transaction.
type reapDatastore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// reapExpiredLeases runs one reap step and returns how many Tasks it reaped. RowsAffected gives
// that count because the driver reports the final SELECT's rows, one per changed Task. It fails
// before any Datastore call on a nil ds, then on an ended ctx, in that order; a typed-nil *sql.DB
// is not caught. Errors match their cause and, once ctx has ended, ctx.Err().
func reapExpiredLeases(ctx context.Context, ds reapDatastore) (reaped int64, err error) {
	if ds == nil {
		return 0, fmt.Errorf("%w: Datastore handle is nil", errInvalidReapInput)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, fmt.Errorf("worker: reap step: %w", ctxErr)
	}
	res, err := ds.ExecContext(ctx, expiryEnforcementStatement)
	if err != nil {
		return 0, wrapStepError(ctx, "reap step", "statement", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, wrapStepError(ctx, "reap step", "rows affected", err)
	}
	return n, nil
}

// reapPassClass is how a finished reap pass ended. It alone decides the pass's log entries and the
// failure-run count. Values start at 1 so the zero value is never a valid class.
type reapPassClass int

const (
	// reapPassStopped: a stop (root cancellation or Shutdown) was observed when the pass ended,
	// whatever it returned. Nothing is logged and the failure-run count is unchanged.
	reapPassStopped reapPassClass = iota + 1
	// reapPassFailed: no stop was observed and the last step returned an error, including a
	// reapStepBound timeout.
	reapPassFailed
	// reapPassSucceeded: no stop was observed and no step failed, even if nothing was reaped.
	reapPassSucceeded
)

// classifyReapPass returns Stopped if stopped, whatever err is; else Failed if err is non-nil; else
// Succeeded. stopped must be the observed stop, not ctx's state alone: Shutdown raises its request
// before runLoop cancels the reaper's context, so checking ctx alone would log a pass ended by
// Shutdown as a success or failure.
func classifyReapPass(stopped bool, err error) reapPassClass {
	switch {
	case stopped:
		return reapPassStopped
	case err != nil:
		return reapPassFailed
	default:
		return reapPassSucceeded
	}
}

// reapOnMainPool is the production reapExpired. It uses the Main pool only, keeping the Heartbeat
// pool free for Lease renewals and commits and leaving the listener's connection alone. Main is
// non-nil because Run requires an Init that rejects a nil Main pool.
func (d *Daemon) reapOnMainPool(ctx context.Context) (reaped int64, err error) {
	return reapExpiredLeases(ctx, d.pools.Main)
}

// startActiveReaper starts runActiveReaper through startGoroutine, so liveGoroutines counts it, and
// returns a channel closed when it exits. If the reaper is disabled (nil newReaperTicker) or a stop
// is already observed, it starts nothing and returns a closed channel, so runLoop can always wait
// on it.
func (d *Daemon) startActiveReaper(ctx context.Context) <-chan struct{} {
	if d.newReaperTicker == nil || d.stopObserved(ctx) {
		done := make(chan struct{})
		close(done)
		return done
	}
	return d.startGoroutine(ctx, d.runActiveReaper)
}

// runActiveReaper runs one reap pass per reaperInterval tick until ctx ends, Shutdown is requested
// (watched directly, since Shutdown raises it before runLoop cancels ctx), or the tick source
// closes, which warns once unless a stop is already observed. Passes run on this goroutine, so they
// never overlap, and the ticker keeps at most one missed tick. select picks at random among ready
// cases, so stopObserved is also checked before the ticker is created, at each iteration and after
// each tick; no pass starts once a stop is visible. A failed pass waits for the next tick. The
// ticker is stopped on every exit.
func (d *Daemon) runActiveReaper(ctx context.Context) {
	if d.stopObserved(ctx) {
		return
	}
	ticker := d.newReaperTicker(d.reaperInterval)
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
				d.logger.WarnContext(ctx, "worker active reaper tick source closed")
				return
			}
		}
		if d.stopObserved(ctx) {
			return
		}
		reaped, err := d.runReapPass(ctx)
		failures = d.logReapPass(ctx, failures, d.stopObserved(ctx), reaped, err)
	}
}

// runReapPass runs reap steps back to back, each under its own reapStepBound, released as soon as
// the step returns. It continues only after a step that reaped exactly reapStepLimit Tasks with no
// stop observed; an error or a smaller batch ends the pass. reaped sums committed steps only: a
// failed step committed nothing, so its count is ignored.
func (d *Daemon) runReapPass(ctx context.Context) (reaped int64, err error) {
	for {
		stepCtx, release := d.withReapStepBound(ctx, reapStepBound)
		n, stepErr := d.reapExpired(stepCtx)
		release()
		if stepErr != nil {
			return reaped, stepErr
		}
		reaped += n
		if n != reapStepLimit || d.stopObserved(ctx) {
			return reaped, nil
		}
	}
}

// logReapPass writes the entries for one pass and returns the new failure-run count. Stopped writes
// nothing and keeps the count. Failed increments it and warns only on the first failure of a run,
// so an outage does not flood the log; later failures log at debug with consecutive_failures.
// Either way the entry carries reaped when earlier steps committed some. Succeeded logs a recovery
// entry if it ends a run, logs reaped at info if any (each means a Lease was lost), and resets the
// count to 0, so a healthy idle reaper is silent. Errors are redacted; Task ids are never logged.
func (d *Daemon) logReapPass(ctx context.Context, failures int, stopped bool, reaped int64, err error) (failuresAfter int) {
	switch classifyReapPass(stopped, err) {
	case reapPassStopped:
		return failures
	case reapPassFailed:
		failures++
		attrs := []any{slog.String("error", d.redactError(err))}
		if failures == 1 {
			if reaped >= 1 {
				attrs = append(attrs, slog.Int64("reaped", reaped))
			}
			d.logger.WarnContext(ctx, "worker reap pass failed", attrs...)
			return failures
		}
		attrs = append(attrs, slog.Int("consecutive_failures", failures))
		if reaped >= 1 {
			attrs = append(attrs, slog.Int64("reaped", reaped))
		}
		d.logger.DebugContext(ctx, "worker reap pass failed", attrs...)
		return failures
	case reapPassSucceeded:
	}
	if failures >= 1 {
		d.logger.InfoContext(ctx, "worker reap pass recovered", slog.Int("consecutive_failures", failures))
	}
	if reaped >= 1 {
		d.logger.InfoContext(ctx, "worker reap pass", slog.Int64("reaped", reaped))
	}
	return 0
}
