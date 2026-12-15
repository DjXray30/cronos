package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"
)

// renewalStatement is TDD §4's Lease Renewal, unchanged apart from whitespace and the trailing ';'
// (a test compares them). It matches only id, Lease token and Worker identity, not state or
// expires_at, so a lapsed Lease that nobody has reclaimed is still renewed. The new expiry comes
// from the Datastore's clock, not the Worker's.
// $1 = Lease TTL in seconds, $2 = Task id, $3 = Lease token, $4 = Worker identity.
const renewalStatement = `UPDATE tasks
SET expires_at = NOW() + ($1 * INTERVAL '1 second')
WHERE id = $2 AND lease_token = $3 AND worker_id = $4`

var (
	// errInvalidRenewalInput is wrapped by every renewLease argument error. Those return before any
	// Datastore call; match them with errors.Is.
	errInvalidRenewalInput = errors.New("worker: invalid renewal input")
	// errUnexpectedRenewalRowCount is wrapped when a renewal matches neither 0 nor 1 rows. The id
	// primary key rules that out, but "renewed" means exactly one row, so any other count fails.
	errUnexpectedRenewalRowCount = errors.New("worker: renewal: unexpected matched row count")
	// errLeaseLost is the heartbeat-derived context's cause when a renewal matched no row: the Lease
	// was cleared or another Worker holds the Task. Downstream code that sees
	// errors.Is(context.Cause(ctx), errLeaseLost) must stop without committing.
	errLeaseLost = errors.New("worker: lease lost")
	// errHeartbeatFailed is the heartbeat-derived context's cause when a renewal errors or outlasts
	// its bound; it wraps the renewal error. The Lease may still be held, but ownership is unproven,
	// so downstream code that sees errors.Is(context.Cause(ctx), errHeartbeatFailed) must not commit.
	errHeartbeatFailed = errors.New("worker: heartbeat failed")
)

// renewalDatastore is the one Heartbeat pool method renewLease needs, so tests can fake it. *sql.DB
// satisfies it.
type renewalDatastore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// lease identifies the Lease a renewal extends: the claimed Task's id, its Lease token and the
// holding Worker's identity. The token is secret: never log it or put it in an error.
type lease struct {
	taskID, token, workerIdentity string
}

// heartbeat holds one claimed Task's heartbeat settings: the Lease, the TTL each renewal sets, the
// renewal interval, and the cancel function of the heartbeat-derived context. The context itself
// is passed as an argument, not stored.
type heartbeat struct {
	lease           lease
	leaseTTLSeconds int
	interval        time.Duration
	cancel          context.CancelCauseFunc
	// workflowID is only for correlation, on heartbeat warnings and renewal spans. It sits outside
	// lease because the renewal statement doesn't match on it.
	workflowID string
	// attemptCount is the attempt_count at claim time, recorded only on renewal spans.
	attemptCount int
}

// renewLease runs one Lease Renewal on ds, a single statement outside any transaction. It returns
// (true, nil) when one row matched, (false, nil) when none did (Lease lost), and (false, err) on
// failure. Bad arguments and an already-ended ctx fail before any Datastore call. Errors never
// contain the Lease token and, apart from argument errors, match ctx.Err() once ctx has ended.
func renewLease(ctx context.Context, ds renewalDatastore, l lease, leaseTTLSeconds int) (renewed bool, err error) {
	if inputErr := validateRenewalInput(ds, l, leaseTTLSeconds); inputErr != nil {
		return false, inputErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, fmt.Errorf("worker: renewal: %w", ctxErr)
	}
	result, err := ds.ExecContext(ctx, renewalStatement, leaseTTLSeconds, l.taskID, l.token, l.workerIdentity)
	if err != nil {
		return false, wrapRenewalError(ctx, "statement", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, wrapRenewalError(ctx, "rows affected", err)
	}
	switch n {
	case 1:
		return true, nil
	case 0:
		return false, nil
	default:
		return false, fmt.Errorf("%w: %d rows matched, want 0 or 1", errUnexpectedRenewalRowCount, n)
	}
}

// validateRenewalInput returns the first failed check, wrapped in errInvalidRenewalInput, in this
// order: nil ds, empty Task id, empty Lease token, blank Worker identity, identity longer than
// maxWorkerIdentityLength runes (Postgres counts VARCHAR length in characters), non-positive Lease
// TTL. Messages name the field, never the token.
func validateRenewalInput(ds renewalDatastore, l lease, leaseTTLSeconds int) error {
	switch problem := workerIdentityProblem(l.workerIdentity); {
	case ds == nil:
		return fmt.Errorf("%w: Datastore handle is nil", errInvalidRenewalInput)
	case l.taskID == "":
		return fmt.Errorf("%w: Task id is empty", errInvalidRenewalInput)
	case l.token == "":
		return fmt.Errorf("%w: Lease token is empty", errInvalidRenewalInput)
	case problem != "":
		return fmt.Errorf("%w: %s", errInvalidRenewalInput, problem)
	case leaseTTLSeconds <= 0:
		return fmt.Errorf("%w: Lease TTL must be greater than 0 (got %d)", errInvalidRenewalInput, leaseTTLSeconds)
	default:
		return nil
	}
}

// wrapRenewalError prefixes err with "worker: renewal: <step>:" and, once ctx has ended, joins
// ctx.Err(), so a timeout or cancellation stays matchable even if the driver reports another error.
func wrapRenewalError(ctx context.Context, step string, err error) error {
	return wrapStepError(ctx, "renewal", step, err)
}

// heartbeatIntervalError returns nil, or an ErrInvalidDependency naming the broken rule: the
// interval must be positive and less than half of LEASE_TTL_SECONDS. scope prefixes the message: ""
// from Init, "claim attempt: " from a claim attempt. interval > (ttl-1)/2 is config.Load's
// 2*interval >= ttl without the overflow. The half-TTL rule is skipped for a non-positive TTL, so
// that TTL's own check reports the real problem.
func heartbeatIntervalError(scope string, intervalSeconds, leaseTTLSeconds int) error {
	switch {
	case intervalSeconds <= 0:
		return fmt.Errorf("%w: %sHEARTBEAT_INTERVAL_SECONDS must be greater than 0 (got %d)",
			ErrInvalidDependency, scope, intervalSeconds)
	case leaseTTLSeconds > 0 && intervalSeconds > (leaseTTLSeconds-1)/2:
		return fmt.Errorf("%w: %sHEARTBEAT_INTERVAL_SECONDS must be less than LEASE_TTL_SECONDS / 2 (got %d and %d)",
			ErrInvalidDependency, scope, intervalSeconds, leaseTTLSeconds)
	default:
		return nil
	}
}

// heartbeatInterval converts a positive seconds setting to a Duration, saturating at math.MaxInt64
// instead of overflowing to a negative value that would make time.NewTicker panic. Despite the
// name, it also converts LEASE_TTL_SECONDS for the commit bound and REAPER_INTERVAL_SECONDS for the
// Active Reaper. Callers reject non-positive values first.
func heartbeatInterval(seconds int) time.Duration {
	if int64(seconds) > math.MaxInt64/int64(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(seconds) * time.Second
}

// heldTaskOutcome is what holdClaimedTask reports after the heartbeat has stopped: the step's
// result, whether an execution ran, and whether the Lease is unproven, in which case nothing may be
// committed.
type heldTaskOutcome struct {
	// result is the step's report; meaningful only when executed is true.
	result executionResult
	// executed reports that an execution ran and should be committed. It is always true in
	// production; test stubs set it false so no commit follows.
	executed bool
	// leaseUnproven reports that the heartbeat ended the context with errLeaseLost or
	// errHeartbeatFailed, so this Worker may no longer own the Task.
	leaseUnproven bool
}

// holdClaimedTask renews task's Lease while handleClaimedTask runs, then stops the heartbeat and
// waits for it before returning, so no renewal overlaps or follows the caller's commit. The
// heartbeat context derives from attemptCtx, never the root (O-2): SIGTERM leaves renewals running
// during the drain, and only the drain bound stops them. Lease loss or a failed renewal cancels the
// context with errLeaseLost or errHeartbeatFailed, reported as leaseUnproven. A renewal that loses
// the race with the step's return records no cause; the commit's own Lease match then decides.
func (d *Daemon) holdClaimedTask(attemptCtx context.Context, task claimedTask) heldTaskOutcome {
	heartbeatCtx, cancel := context.WithCancelCause(attemptCtx)
	defer cancel(nil)
	hb := heartbeat{
		lease:           lease{taskID: task.id, token: task.leaseToken, workerIdentity: d.workerIdentity},
		leaseTTLSeconds: d.cfg.LeaseTTLSeconds,
		interval:        heartbeatInterval(d.cfg.HeartbeatIntervalSeconds),
		cancel:          cancel,
		workflowID:      task.workflowID,
		attemptCount:    task.attemptCount,
	}
	heartbeatDone := d.startGoroutine(heartbeatCtx, func(ctx context.Context) { d.runHeartbeat(ctx, hb) })
	result, executed := d.handleClaimedTask(heartbeatCtx, task)
	cancel(nil)
	<-heartbeatDone
	cause := context.Cause(heartbeatCtx)
	return heldTaskOutcome{
		result:        result,
		executed:      executed,
		leaseUnproven: errors.Is(cause, errLeaseLost) || errors.Is(cause, errHeartbeatFailed),
	}
}

// runHeartbeat renews hb's Lease once per interval, starting one interval in. The ticker buffers at
// most one tick, so slow renewals don't queue up. The first Lease loss or failure cancels ctx with
// the matching cause and ends the heartbeat without retry. If ctx ends first it returns at once and
// ignores any renewal in flight, so a cancellation is never reported as a failure. Each renewal
// records one lease renewal span, ended before ctx is cancelled; endHeartbeat logs on that span's
// context, so a loss or failure warning carries the renewal's span_id.
func (d *Daemon) runHeartbeat(ctx context.Context, hb heartbeat) {
	ticker := d.newHeartbeatTicker(hb.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
		}
		if ctx.Err() != nil {
			return
		}
		spanCtx, span := d.startRenewalSpan(ctx, hb)
		renewed, err := d.renewWithinBound(spanCtx, hb)
		if ctx.Err() != nil {
			d.endRenewalSpan(span, renewalCancelled, nil)
			return
		}
		if err != nil {
			d.endRenewalSpan(span, renewalFailed, err)
			d.endHeartbeat(spanCtx, hb, fmt.Errorf("%w: %w", errHeartbeatFailed, err), err)
			return
		}
		if !renewed {
			d.endRenewalSpan(span, renewalLeaseLost, nil)
			d.endHeartbeat(spanCtx, hb, errLeaseLost, nil)
			return
		}
		d.endRenewalSpan(span, renewalRenewed, nil)
	}
}

// renewWithinBound runs one renewal on the Heartbeat pool, bounded by the heartbeat interval. The
// bound covers waiting for a pool connection as well as the statement, so a renewal never overlaps
// the next one; overrunning it counts as a failure.
func (d *Daemon) renewWithinBound(ctx context.Context, hb heartbeat) (bool, error) {
	renewalCtx, release := d.withRenewalBound(ctx, hb.interval)
	defer release()
	return renewLease(renewalCtx, d.pools.Heartbeat, hb.lease, hb.leaseTTLSeconds)
}

// endHeartbeat cancels the heartbeat context with cause and logs one warning, but only if cause is
// the one recorded. If the step's return or a parent cancellation got there first it logs nothing,
// so the log always agrees with context.Cause. The check is by identity, not errors.Is, because
// only the exact value proves this call won. The warning is "worker lease lost" when renewErr is
// nil, otherwise "worker heartbeat failed" with renewErr redacted (cause would repeat the
// errHeartbeatFailed prefix). The Lease token is never logged. ctx is the renewal span's context,
// which adds only the span as a value: context.Cause still reads the heartbeat context, and the
// warning carries the renewal's span_id.
func (d *Daemon) endHeartbeat(ctx context.Context, hb heartbeat, cause, renewErr error) {
	hb.cancel(cause)
	if any(context.Cause(ctx)) != any(cause) {
		return
	}
	if renewErr == nil {
		d.logger.WarnContext(ctx, "worker lease lost",
			slog.String("task_id", hb.lease.taskID),
			slog.String("workflow_id", hb.workflowID))
		return
	}
	d.logger.WarnContext(ctx, "worker heartbeat failed",
		slog.String("task_id", hb.lease.taskID),
		slog.String("workflow_id", hb.workflowID),
		slog.String("error", d.redactError(renewErr)))
}
