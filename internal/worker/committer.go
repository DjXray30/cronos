package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"

	"cronos/internal/db"
	"cronos/internal/task"
	"cronos/internal/tracing"
)

// successCommitStatement is TDD §5's Commit-Time Lease Revalidation; a test checks it matches the
// TDD apart from whitespace and the trailing ';'. It writes Succeeded and the result only while
// this Worker's Lease is live by the Datastore's clock, so 0 matched rows means the Lease was lost.
// $1 = result payload JSON text, $2 = Task id, $3 = Lease token, $4 = Worker identity.
const successCommitStatement = `UPDATE tasks
SET state = 'Succeeded',
    lease_token = NULL,
    result_payload = $1
WHERE id = $2
  AND lease_token = $3
  AND worker_id = $4
  AND expires_at > NOW()`

// retryCommitStatement is TDD §6's retry UPDATE as amended by S-18. Under the same live-Lease guard
// as the other commits, it returns the Task to Eligible, clears the Lease and worker_id, and delays
// the next claim by $4 minutes from the Datastore's NOW().
// $1 = Task id, $2 = Lease token, $3 = Worker identity, $4 = backoff minutes from backoffMinutes.
const retryCommitStatement = `UPDATE tasks
SET state = 'Eligible',
    lease_token = NULL,
    worker_id = NULL,
    next_eligible_at = NOW() + ($4 * INTERVAL '1 minute')
WHERE id = $1 AND lease_token = $2 AND worker_id = $3 AND expires_at > NOW()`

// notifyEligibleStatement wakes listening Workers for a retried Task. It runs inside the retry
// transaction, so PostgreSQL delivers it only if the retry commits. pg_notify is used because
// NOTIFY can't take a parameter. $1 = Task id.
const notifyEligibleStatement = `SELECT pg_notify('task_eligible', $1)`

// terminalCommitStatement is TDD §6's poison-Task UPDATE, verbatim apart from whitespace. It writes
// Failed and clears the Lease under the same live-Lease guard as the other commits, so a lost Lease
// matches 0 rows. It opens the terminal transaction; evaluateOnFailure runs next in it.
// $1 = Task id, $2 = Lease token, $3 = Worker identity.
const terminalCommitStatement = `UPDATE tasks SET state = 'Failed', lease_token = NULL
WHERE id = $1 AND lease_token = $2 AND worker_id = $3 AND expires_at > NOW()`

// maxBackoffExponent is the largest attempt count n for which NOW() + 2^n minutes is exact and fits
// timestamptz; 2^38 minutes overruns its range. It is an overflow limit, not a backoff cap.
const maxBackoffExponent = 37

var (
	// errInvalidCommitInput is wrapped by every commit argument error. These are returned before
	// any Datastore call.
	errInvalidCommitInput = errors.New("worker: invalid commit input")
	// errUnexpectedCommitRowCount is wrapped when a commit matches a row count other than 0 or 1.
	// The id primary key rules that out; it is checked so "committed" always means exactly one row.
	errUnexpectedCommitRowCount = errors.New("worker: commit: unexpected matched row count")
	// errBackoffNotRepresentable is wrapped when an attempt count is outside 1..maxBackoffExponent,
	// so no exact retry time exists. The retry fails before any Datastore call rather than capping.
	errBackoffNotRepresentable = errors.New("worker: commit: backoff time not representable")
)

// commitDatastore is all a commit needs from the Heartbeat pool: BeginTx, because every commit
// (success, retry, terminal) runs entirely inside one transaction. *sql.DB satisfies it in
// production; tests can pass a *sql.Conn.
type commitDatastore interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// commitPath is the write chosen for an executed Task. The zero value, commitPathNone, writes
// nothing.
type commitPath int

const (
	// commitPathNone writes nothing (Cancelled or unknown outcome, or unproven Lease); the Task is
	// left for its Lease to expire.
	commitPathNone commitPath = iota
	// commitPathSuccess writes Succeeded and the result (TDD §5).
	commitPathSuccess
	// commitPathRetry returns the Task to Eligible after a backoff and notifies task_eligible
	// (TDD §6).
	commitPathRetry
	// commitPathTerminal writes Failed once no attempts remain (TDD §6).
	commitPathTerminal
)

// targetState is the Task State the path writes, used for the "state" log attribute and in error
// text. It is "" for commitPathNone.
func (p commitPath) targetState() task.State {
	switch p {
	case commitPathSuccess:
		return task.StateSucceeded
	case commitPathRetry:
		return task.StateEligible
	case commitPathTerminal:
		return task.StateFailed
	case commitPathNone:
		return ""
	default:
		return ""
	}
}

// commitOutcome is the result of one commit decision, logged as the "outcome" attribute.
type commitOutcome string

const (
	// commitCommitted: exactly one row matched and the write was committed.
	commitCommitted commitOutcome = "committed"
	// commitRejected: no row matched because the Lease was lost, so the result is discarded. This
	// is expected, not an error.
	commitRejected commitOutcome = "rejected"
	// commitFailed: the commit errored and nothing was written. It is not retried; the Task is
	// reclaimed once its Lease expires.
	commitFailed commitOutcome = "failed"
	// commitSkipped: no commit was attempted, because the execution was Cancelled or the Lease is
	// unproven.
	commitSkipped commitOutcome = "skipped"
)

// resultPayload is the JSON stored in tasks.result_payload. The fields are pointers so a no-op
// Success, where no request was answered, encodes as {}, while an answered one keeps an empty body
// and a false body_truncated. Body is stored as text even when the receiver answered with JSON.
type resultPayload struct {
	StatusCode    *int    `json:"status_code,omitempty"`
	Body          *string `json:"body,omitempty"`
	BodyTruncated *bool   `json:"body_truncated,omitempty"`
}

// chooseCommit picks the write for an execution outcome. attemptCount already includes this claim,
// so with maxTaskAttempts 3 the third failure is terminal. Permanent and transient failures are
// treated alike; Cancelled and unknown outcomes write nothing.
func chooseCommit(outcome executionOutcome, attemptCount, maxTaskAttempts int) commitPath {
	switch outcome {
	case executionSucceeded:
		return commitPathSuccess
	case executionPermanentFailure, executionTransientFailure:
		if attemptCount < maxTaskAttempts {
			return commitPathRetry
		}
		return commitPathTerminal
	case executionCancelled:
		return commitPathNone
	default:
		return commitPathNone
	}
}

// validateCommitInput returns nil or the first failed check, wrapped in errInvalidCommitInput, in
// this order: nil ds, empty Task id, empty Lease token, unusable Worker identity, attempt count
// below 1. Messages name the field but never include the token.
func validateCommitInput(ds commitDatastore, l lease, attemptCount int) error {
	switch problem := workerIdentityProblem(l.workerIdentity); {
	case ds == nil:
		return fmt.Errorf("%w: Datastore handle is nil", errInvalidCommitInput)
	case l.taskID == "":
		return fmt.Errorf("%w: Task id is empty", errInvalidCommitInput)
	case l.token == "":
		return fmt.Errorf("%w: Lease token is empty", errInvalidCommitInput)
	case problem != "":
		return fmt.Errorf("%w: %s", errInvalidCommitInput, problem)
	case attemptCount <= 0:
		return fmt.Errorf("%w: attempt count must be greater than 0 (got %d)", errInvalidCommitInput, attemptCount)
	default:
		return nil
	}
}

// wrapCommitError prefixes err with "worker: commit: <state>: <step>:". Once ctx has ended it also
// joins ctx.Err(), because drivers don't always return it, so errors.Is still finds the
// cancellation or timeout; logCommit relies on that.
func wrapCommitError(ctx context.Context, state task.State, step string, err error) error {
	return fmt.Errorf("worker: commit: %s: %s: %w", state, step, db.JoinContextError(ctx, err))
}

// checkMatchedRows maps a commit's matched row count to its outcome: 1 is committed, 0 rejected
// (Lease lost), and any other count failed with errUnexpectedCommitRowCount.
func checkMatchedRows(ctx context.Context, state task.State, n int64) (commitOutcome, error) {
	switch n {
	case 1:
		return commitCommitted, nil
	case 0:
		return commitRejected, nil
	default:
		return commitFailed, wrapCommitError(ctx, state, "rows affected",
			fmt.Errorf("%w: %d", errUnexpectedCommitRowCount, n))
	}
}

// backoffMinutes returns the retry delay, 2^attemptCount minutes, for 1 <= attemptCount <=
// maxBackoffExponent, and errBackoffNotRepresentable otherwise. It never caps or rounds.
func backoffMinutes(attemptCount int) (int64, error) {
	if attemptCount < 1 || attemptCount > maxBackoffExponent {
		return 0, fmt.Errorf("%w (attempt count %d)", errBackoffNotRepresentable, attemptCount)
	}
	return int64(1) << attemptCount, nil
}

// storableBodyText makes body storable as a JSONB string, which rejects invalid UTF-8 and NUL. Each
// invalid byte and each NUL becomes one U+FFFD (strings.ToValidUTF8 would collapse a run of invalid
// bytes into one); valid text is kept.
func storableBodyText(body []byte) string {
	var b strings.Builder
	b.Grow(len(body))
	for i := 0; i < len(body); {
		r, width := utf8.DecodeRune(body[i:])
		switch {
		case r == utf8.RuneError && width == 1:
			b.WriteRune(utf8.RuneError)
		case r == 0:
			b.WriteRune(utf8.RuneError)
		default:
			b.WriteRune(r)
		}
		i += width
	}
	return b.String()
}

// encodeResultPayload returns the result_payload JSON text for a successful execution: status_code,
// sanitized body and body_truncated when a request was answered (statusCode != 0), otherwise {}.
// Try counts and the failure reason are not stored.
func encodeResultPayload(result executionResult) (string, error) {
	var payload resultPayload
	if result.statusCode != 0 {
		statusCode, body, truncated := result.statusCode, storableBodyText(result.body), result.truncated
		payload = resultPayload{StatusCode: &statusCode, Body: &body, BodyTruncated: &truncated}
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("worker: encode result payload: %w", err)
	}
	return string(encoded), nil
}

// commitSuccess marks l's Task Succeeded with resultJSON and runs evaluateOnSuccess in the same
// transaction, so the success, the dependents it unlocks, their task_eligible notifications and any
// Workflow completion commit together or not at all. The evaluation runs nowhere else, so a success
// committed without it would leave the dependents Pending for good. If the update matches 0 rows,
// the Lease was lost: it rolls back without evaluating and returns rejected, with the rollback
// error if the rollback failed. Any other error rolls back and returns failed, any rollback error
// joined; the Task stays Claimed and is retried once its Lease expires. Bad arguments and an ended
// ctx fail before any Datastore call; attemptCount is only validated. Errors never contain the
// Lease token or the result.
func commitSuccess(ctx context.Context, ds commitDatastore, l lease, attemptCount int, resultJSON string) (commitOutcome, error) {
	const state = task.StateSucceeded
	if inputErr := validateCommitInput(ds, l, attemptCount); inputErr != nil {
		return commitFailed, inputErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return commitFailed, wrapCommitError(ctx, state, "context", ctxErr)
	}
	return commitInTransaction(ctx, ds, state, l.evaluateSuccessInTx,
		successCommitStatement, resultJSON, l.taskID, l.token, l.workerIdentity)
}

// evaluateSuccessInTx is commitSuccess's afterUpdate: it runs evaluateOnSuccess on tx, so the
// unlocked dependents and any Workflow completion commit with the success. An error rolls the
// success back.
func (l lease) evaluateSuccessInTx(ctx context.Context, tx *sql.Tx) error {
	// These counts are recorded only on the DAG evaluation span; the commit log omits them.
	spanCtx, span := l.startDAGSpan(ctx, tracing.EvaluationSuccess)
	evaluation, err := evaluateOnSuccess(spanCtx, tx, l.taskID)
	endDAGSpan(span, evaluation.newlyEligible, &evaluation.workflowSucceeded, err)
	if err != nil {
		return wrapCommitError(ctx, task.StateSucceeded, "evaluate", err)
	}
	return nil
}

// commitInTransaction is the begin / update / commit-or-roll-back sequence shared by the success,
// retry and terminal commits. It runs query with args in a new transaction on ds and acts on the
// matched row count: 0 (Lease lost) rolls back and returns rejected, with the rollback error if
// any; 1 runs afterUpdate on tx, then commits; any other count returns failed. Any error while tx
// is open rolls it back, joining any rollback error. state labels errors. Callers validate input
// and check ctx first.
func commitInTransaction(ctx context.Context, ds commitDatastore, state task.State,
	afterUpdate func(ctx context.Context, tx *sql.Tx) error, query string, args ...any,
) (outcome commitOutcome, err error) {
	tx, err := ds.BeginTx(ctx, nil)
	if err != nil {
		return commitFailed, wrapCommitError(ctx, state, "begin", err)
	}
	finished := false
	defer func() {
		if finished {
			return
		}
		if rbErr := db.RollbackUnlessDone(tx); rbErr != nil {
			err = errors.Join(err, wrapCommitError(ctx, state, "rollback", rbErr))
		}
	}()

	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return commitFailed, wrapCommitError(ctx, state, "update", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return commitFailed, wrapCommitError(ctx, state, "rows affected", err)
	}
	if n == 0 {
		finished = true
		if rbErr := db.RollbackUnlessDone(tx); rbErr != nil {
			return commitRejected, wrapCommitError(ctx, state, "rollback", rbErr)
		}
		return commitRejected, nil
	}
	if n != 1 {
		return checkMatchedRows(ctx, state, n)
	}
	// An afterUpdate error returns with finished still false, so the deferred rollback undoes the
	// update. finished is set before Commit, not after, because Commit ends the transaction even
	// when it fails, leaving nothing to roll back.
	if err := afterUpdate(ctx, tx); err != nil {
		return commitFailed, err
	}
	finished = true
	if err := tx.Commit(); err != nil {
		return commitFailed, wrapCommitError(ctx, state, "commit", err)
	}
	return commitCommitted, nil
}

// commitTerminal marks l's Task Failed and runs evaluateOnFailure in the same transaction, so the
// Task, its Pending or Eligible transitive dependents and its Workflow fail together or not at all.
// Nothing revisits a Failed Task, so a failure committed without its cascade would leave the
// dependents and the Workflow Pending for good. 0 matched rows means the Lease was lost: it rolls
// back without evaluating and returns rejected, with the rollback error if any. Any other error
// rolls back and returns failed, joining any rollback error; the Task stays Claimed and is
// reclaimed once its Lease expires. Unlike a retry, it sends no notification: a Failed Task can't
// be claimed. Bad arguments and an ended ctx fail before any Datastore call; attemptCount is only
// validated. Errors never contain the Lease token.
func commitTerminal(ctx context.Context, ds commitDatastore, l lease, attemptCount int) (commitOutcome, error) {
	const state = task.StateFailed
	if inputErr := validateCommitInput(ds, l, attemptCount); inputErr != nil {
		return commitFailed, inputErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return commitFailed, wrapCommitError(ctx, state, "context", ctxErr)
	}
	return commitInTransaction(ctx, ds, state, l.evaluateFailureInTx,
		terminalCommitStatement, l.taskID, l.token, l.workerIdentity)
}

// evaluateFailureInTx is commitTerminal's afterUpdate: it runs evaluateOnFailure on tx, so the
// cascade and the Workflow's failure commit with the Task's. An error rolls the terminal commit
// back.
func (l lease) evaluateFailureInTx(ctx context.Context, tx *sql.Tx) error {
	// The cascade count is recorded only on the DAG evaluation span; the commit log omits it.
	spanCtx, span := l.startDAGSpan(ctx, tracing.EvaluationFailure)
	cascaded, err := evaluateOnFailure(spanCtx, tx, l.taskID)
	endDAGSpan(span, cascaded, nil, err)
	if err != nil {
		return wrapCommitError(ctx, task.StateFailed, "evaluate", err)
	}
	return nil
}

// commitRetry returns l's Task to Eligible with a 2^attemptCount-minute backoff and notifies
// task_eligible, both in one transaction so the notification is sent only if the retry commits.
// Input, ctx and backoff are checked before any Datastore call. 0 matched rows rolls back and
// returns rejected, with the rollback error if there was one; any other problem rolls back (its
// error joined) and returns failed. Errors never contain the token or a time.
func commitRetry(ctx context.Context, ds commitDatastore, l lease, attemptCount int) (commitOutcome, error) {
	const state = task.StateEligible
	if inputErr := validateCommitInput(ds, l, attemptCount); inputErr != nil {
		return commitFailed, inputErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return commitFailed, wrapCommitError(ctx, state, "context", ctxErr)
	}
	minutes, err := backoffMinutes(attemptCount)
	if err != nil {
		return commitFailed, wrapCommitError(ctx, state, "backoff", err)
	}
	return commitInTransaction(ctx, ds, state, l.notifyRetryInTx,
		retryCommitStatement, l.taskID, l.token, l.workerIdentity, minutes)
}

// notifyRetryInTx is commitRetry's afterUpdate: it queues task_eligible for l's Task on tx.
// PostgreSQL delivers a notification only when its transaction commits, so no Worker wakes for a
// retry that rolled back. An error rolls the retry back.
func (l lease) notifyRetryInTx(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, notifyEligibleStatement, l.taskID); err != nil {
		return wrapCommitError(ctx, task.StateEligible, "notify", err)
	}
	return nil
}

// Commit log messages. Their text is part of contract §4; don't reword them.
const (
	// msgTaskCommit is the debug entry logged exactly once per executed Task, whatever the outcome.
	msgTaskCommit = "worker task commit"
	// msgCommitRejected is the warning for a commit rejected because the Lease was lost.
	msgCommitRejected = "worker commit rejected"
	// msgCommitFailed is the warning for a commit error. It is not logged when the drain bound
	// cancelled the attempt, which is an expected shutdown.
	msgCommitFailed = "worker commit failed"
)

// maxTaskAttemptsError returns nil, or ErrInvalidDependency if MAX_TASK_ATTEMPTS is below 1. Init
// and every claim attempt check it, because a hand-built Config can bypass config.Load's check.
// scope prefixes the message: "" from Init, "claim attempt: " from a claim attempt.
func maxTaskAttemptsError(scope string, maxTaskAttempts int) error {
	if maxTaskAttempts > 0 {
		return nil
	}
	return fmt.Errorf("%w: %sMAX_TASK_ATTEMPTS must be greater than 0 (got %d)", ErrInvalidDependency, scope, maxTaskAttempts)
}

// commitClaimedTask records an executed Task's outcome after its heartbeat has stopped, so no
// renewal overlaps the commit. It skips the Datastore when the Lease is unproven or the outcome
// needs no write. Otherwise it issues one commit on the Heartbeat pool under attemptCtx, which
// SIGTERM doesn't cancel (only the drain bound does), bounded by LEASE_TTL_SECONDS because past
// that the Lease has expired and the commit could only be rejected. A failed commit is not retried.
// A commit sent to the Datastore records one task commit span; a skipped commit records none.
// A sent commit is logged on attemptCtx with the commit span attached, not on spanCtx: spanCtx
// carries the commit bound, and logCommit would take its timeout for a drain cancellation and
// skip the warning. A skipped commit has no span, so it logs on attemptCtx (the Workflow root).
func (d *Daemon) commitClaimedTask(attemptCtx context.Context, claimed claimedTask, held heldTaskOutcome) {
	path := commitPathNone
	if !held.leaseUnproven {
		path = chooseCommit(held.result.outcome, claimed.attemptCount, d.cfg.MaxTaskAttempts)
	}
	if path == commitPathNone {
		d.logCommit(attemptCtx, claimed, path, commitSkipped, nil)
		return
	}
	commitCtx, release := d.withCommitBound(attemptCtx, heartbeatInterval(d.cfg.LeaseTTLSeconds))
	defer release()
	spanCtx, span := d.startCommitSpan(commitCtx, claimed, path)
	outcome, err := d.runCommit(spanCtx, claimed, path, held.result)
	d.endCommitSpan(attemptCtx, span, outcome, err)
	d.logCommit(trace.ContextWithSpan(attemptCtx, span), claimed, path, outcome, err)
}

// runCommit issues the commit for path on the Heartbeat pool, using claimed's Lease and this
// Worker's identity. A success result that fails to encode counts as a failed commit.
func (d *Daemon) runCommit(ctx context.Context, claimed claimedTask, path commitPath, result executionResult) (commitOutcome, error) {
	l := lease{taskID: claimed.id, token: claimed.leaseToken, workerIdentity: d.workerIdentity}
	switch path {
	case commitPathSuccess:
		resultJSON, err := encodeResultPayload(result)
		if err != nil {
			return commitFailed, wrapCommitError(ctx, path.targetState(), "encode result", err)
		}
		return commitSuccess(ctx, d.pools.Heartbeat, l, claimed.attemptCount, resultJSON)
	case commitPathRetry:
		return commitRetry(ctx, d.pools.Heartbeat, l, claimed.attemptCount)
	case commitPathTerminal:
		return commitTerminal(ctx, d.pools.Heartbeat, l, claimed.attemptCount)
	case commitPathNone:
		return commitSkipped, nil
	default:
		return commitSkipped, nil
	}
}

// logCommit logs one commit: at most one warning, then always the msgTaskCommit debug entry with
// the outcome and, unless skipped, the target state. A rejection warns, adding the redacted error
// only if the rollback also failed. A failure warns with the redacted error unless the drain bound
// cancelled ctx, the attempt context, which is an expected shutdown; a commit-bound timeout ends
// only the commit's child context, so it still warns. The payload, result and Lease token are
// never logged.
func (d *Daemon) logCommit(ctx context.Context, claimed claimedTask, path commitPath, outcome commitOutcome, err error) {
	state := string(path.targetState())
	taskAttrs := []any{
		slog.String("task_id", claimed.id),
		slog.String("workflow_id", claimed.workflowID),
		slog.Int("attempt_count", claimed.attemptCount),
	}
	switch outcome {
	case commitRejected:
		attrs := append(append([]any{}, taskAttrs...), slog.String("state", state))
		if err != nil {
			attrs = append(attrs, slog.String("error", d.redactError(err)))
		}
		d.logger.WarnContext(ctx, msgCommitRejected, attrs...)
	case commitFailed:
		if ctx.Err() == nil || !errors.Is(err, ctx.Err()) {
			attrs := append(append([]any{}, taskAttrs...),
				slog.String("state", state), slog.String("error", d.redactError(err)))
			d.logger.WarnContext(ctx, msgCommitFailed, attrs...)
		}
	case commitCommitted, commitSkipped:
	}
	attrs := append(append([]any{}, taskAttrs...), slog.String("outcome", string(outcome)))
	if outcome != commitSkipped {
		attrs = append(attrs, slog.String("state", state))
	}
	d.logger.DebugContext(ctx, msgTaskCommit, attrs...)
}
