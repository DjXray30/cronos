// DAG evaluation on the success path (S-21) and the terminal-failure path (S-22). Each runs on its
// commit's transaction after the Task's update has matched exactly one row, so its writes and
// notifications take effect only if that commit does. On success, Pending dependents whose
// prerequisites have all succeeded become Eligible, with one task_eligible notification each, and
// the Workflow becomes Succeeded once all its Tasks have. On terminal failure, every Pending or
// Eligible Task downstream of the failed one becomes Failed, as does the Workflow; nothing is
// notified.

package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// workflowLockStatement locks the committed Task's Workflow row. Both evaluations take it first, so
// commits in one Workflow evaluate one at a time, and because each read-committed statement takes a
// fresh snapshot, the statements after it see every commit that held the lock earlier. Without it,
// two concurrent successes could each read the other's Task as not yet Succeeded, and neither would
// unlock their shared dependent or complete the Workflow. Both paths lock in TDD §2's order (Task
// row, this row, then dependents), so they can't deadlock. FOR NO KEY UPDATE is the mode the
// Workflow UPDATEs take anyway, and it doesn't block foreign-key checks. Expects exactly 1 row.
// $1 = Task id.
const workflowLockStatement = `SELECT id FROM workflows
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)
FOR NO KEY UPDATE`

// eligibilityStatement is TDD §2 step 2 with the Task id renumbered from $2 to $1. It moves each
// Pending direct dependent whose prerequisites have all succeeded to Eligible, changing only state,
// and queues one task_eligible notification per moved Task, sent only on commit. Its row count is
// the number of Tasks moved, 0 or more. $1 = Task id.
const eligibilityStatement = `WITH newly_eligible AS (
    UPDATE tasks t
    SET state = 'Eligible'
    WHERE t.state = 'Pending'
      AND t.id IN (SELECT dependent_id FROM task_edges WHERE prereq_id = $1)
      AND NOT EXISTS (
        SELECT 1 FROM task_edges e
        JOIN tasks pt ON e.prereq_id = pt.id
        WHERE e.dependent_id = t.id AND pt.state != 'Succeeded'
      )
    RETURNING t.id
)
SELECT pg_notify('task_eligible', id::text) FROM newly_eligible`

// workflowCompletionStatement is TDD §2 step 3 with the Task id renumbered from $2 to $1. Once every
// Task in the committed Task's Workflow is Succeeded, it sets the Workflow Succeeded, with
// updated_at from the Datastore's clock. Matches 0 rows (some Task, possibly Failed, isn't
// Succeeded) or 1. $1 = Task id.
const workflowCompletionStatement = `UPDATE workflows
SET status = 'Succeeded', updated_at = NOW()
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)
  AND NOT EXISTS (
    SELECT 1 FROM tasks WHERE workflow_id = (SELECT workflow_id FROM tasks WHERE id = $1) AND state != 'Succeeded'
  )`

// failureCascadeStatement is TDD §7's recursive cascade with its state predicate narrowed from
// state != 'Failed' to state IN ('Pending', 'Eligible') ([ASSUMPTION] CASCADE_PENDING_ELIGIBLE_ONLY).
// It sets every Pending or Eligible transitive dependent of the committed Task Failed, changing
// nothing but state, not even updated_at. The narrowing skips a Claimed dependent, whose Lease
// holder's success commit could otherwise overwrite Failed, and a Succeeded one, which is
// terminal; the traversal still continues past both. In production every dependent is Pending or
// Failed, so either predicate writes the same rows. UNION and the IN semi-join write each Task once
// however many paths reach it. Row count = Tasks moved, 0 or more. $1 = Task id.
const failureCascadeStatement = `WITH RECURSIVE cascade_tasks AS (
    SELECT dependent_id AS id FROM task_edges WHERE prereq_id = $1
    UNION
    SELECT e.dependent_id FROM task_edges e
    INNER JOIN cascade_tasks ct ON e.prereq_id = ct.id
)
UPDATE tasks
SET state = 'Failed'
WHERE id IN (SELECT id FROM cascade_tasks) AND state IN ('Pending', 'Eligible')`

// workflowFailureStatement is TDD §6's Workflow-failure UPDATE, verbatim ([ASSUMPTION]
// TDD_STATEMENTS_VERBATIM): it sets the committed Task's Workflow Failed, with updated_at from the
// Datastore's clock. It has no status guard, so a later terminal failure in the same Workflow
// matches again and re-stamps updated_at. Expects exactly 1 row. $1 = Task id.
const workflowFailureStatement = `UPDATE workflows SET status = 'Failed', updated_at = NOW()
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)`

var (
	// errInvalidEvaluationInput is wrapped when either evaluator gets a nil ds or an empty Task id.
	// It is returned before any Datastore call.
	errInvalidEvaluationInput = errors.New("worker: DAG evaluation: invalid input")
	// errUnexpectedEvaluationRowCount is wrapped when a statement's row count breaks an invariant:
	// the Workflow lock and the Workflow failure must match exactly 1 row, the completion at most 1.
	// The commit then fails and rolls back.
	errUnexpectedEvaluationRowCount = errors.New("worker: DAG evaluation: unexpected row count")
)

// evaluationDatastore is ExecContext alone, all the evaluators call. Production passes the success
// or terminal commit's *sql.Tx; a pool would instead run each statement in its own transaction,
// apart from the commit. Tests can pass a fake with no SQL driver.
type evaluationDatastore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// dagEvaluation reports what one evaluation changed: newlyEligible, the dependents moved to
// Eligible (one notification each), and workflowSucceeded, whether this commit completed the
// Workflow. commitSuccess ignores it; tests read it.
type dagEvaluation struct {
	newlyEligible     int64
	workflowSucceeded bool
}

// evaluateOnSuccess runs the DAG evaluation for taskID on ds: the Workflow lock, then eligibility,
// then completion, each with taskID as its only parameter. It neither commits nor rolls back; ds's
// transaction belongs to the caller. A nil ds, an empty taskID or an ended ctx fails first, in that
// order, before any call. The first failing statement stops the sequence and returns the zero
// dagEvaluation with an error that names its step and matches its cause and, once ctx has ended,
// ctx.Err().
func evaluateOnSuccess(ctx context.Context, ds evaluationDatastore, taskID string) (dagEvaluation, error) {
	switch {
	case ds == nil:
		return dagEvaluation{}, fmt.Errorf("%w: Datastore handle is nil", errInvalidEvaluationInput)
	case taskID == "":
		return dagEvaluation{}, fmt.Errorf("%w: Task id is empty", errInvalidEvaluationInput)
	case ctx.Err() != nil:
		return dagEvaluation{}, wrapEvaluationError(ctx, "context", ctx.Err())
	}

	if _, err := execCounted(ctx, ds, "workflow lock", workflowLockStatement, taskID, 1, 1); err != nil {
		return dagEvaluation{}, err
	}
	eligible, err := execCounted(ctx, ds, "eligibility", eligibilityStatement, taskID, 0, -1)
	if err != nil {
		return dagEvaluation{}, err
	}
	completed, err := execCounted(ctx, ds, "completion", workflowCompletionStatement, taskID, 0, 1)
	if err != nil {
		return dagEvaluation{}, err
	}
	return dagEvaluation{newlyEligible: eligible, workflowSucceeded: completed == 1}, nil
}

// evaluateOnFailure applies taskID's terminal failure to the rest of its Workflow on ds: the
// Workflow lock, the cascade, then the Workflow failure, each taking taskID as $1. It returns the
// number of Tasks the cascade moved to Failed. It neither commits nor rolls back; ds's transaction
// belongs to the caller. A nil ds, an empty taskID or an ended ctx fails first, in that order,
// before any call. The first failing statement stops the sequence and returns 0 with an error that
// names its step and matches its cause and, once ctx has ended, ctx.Err().
func evaluateOnFailure(ctx context.Context, ds evaluationDatastore, taskID string) (cascaded int64, err error) {
	switch {
	case ds == nil:
		return 0, fmt.Errorf("%w: Datastore handle is nil", errInvalidEvaluationInput)
	case taskID == "":
		return 0, fmt.Errorf("%w: Task id is empty", errInvalidEvaluationInput)
	case ctx.Err() != nil:
		return 0, wrapEvaluationError(ctx, "context", ctx.Err())
	}

	if _, err = execCounted(ctx, ds, "workflow lock", workflowLockStatement, taskID, 1, 1); err != nil {
		return 0, err
	}
	cascaded, err = execCounted(ctx, ds, "cascade", failureCascadeStatement, taskID, 0, -1)
	if err != nil {
		return 0, err
	}
	if _, err = execCounted(ctx, ds, "workflow failure", workflowFailureStatement, taskID, 1, 1); err != nil {
		return 0, err
	}
	return cascaded, nil
}

// execCounted runs query with taskID as $1 and returns its RowsAffected count, failing with
// errUnexpectedEvaluationRowCount if it is below lowest or, when highest >= 0, above highest. The
// two SELECTs go through ExecContext too: pgx reports their returned-row count as RowsAffected
// (from the "SELECT n" command tag), and Exec still runs them to completion, so the lock is taken
// and every pg_notify fires. Errors are labelled step, or "<step> rows affected" for the count.
func execCounted(ctx context.Context, ds evaluationDatastore, step, query, taskID string, lowest, highest int64) (int64, error) {
	res, err := ds.ExecContext(ctx, query, taskID)
	if err != nil {
		return 0, wrapEvaluationError(ctx, step, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, wrapEvaluationError(ctx, step+" rows affected", err)
	}
	if n < lowest || (highest >= 0 && n > highest) {
		return 0, wrapEvaluationError(ctx, step+" rows affected", fmt.Errorf("%w: %d", errUnexpectedEvaluationRowCount, n))
	}
	return n, nil
}

// wrapEvaluationError prefixes err with "worker: DAG evaluation: <step>:" via wrapStepError, which
// also joins ctx.Err() once ctx has ended.
func wrapEvaluationError(ctx context.Context, step string, err error) error {
	return wrapStepError(ctx, "DAG evaluation", step, err)
}
