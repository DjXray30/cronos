// DAG evaluation on the success path (S-21). It runs inside a success commit's transaction once the
// update has matched exactly one row: the committed Task's ready Pending dependents become
// Eligible, each with a task_eligible notification, and the Workflow becomes Succeeded once all its
// Tasks have. All of it, notifications included, takes effect only if that transaction commits.

package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// workflowLockStatement locks the committed Task's Workflow row so that success commits in one
// Workflow evaluate one at a time. Under read committed, two concurrent commits could otherwise
// each read the other's Task as not yet Succeeded, and neither would unlock their shared dependent
// or complete the Workflow. Once the lock is granted, the later statements see every commit that
// held it before. FOR NO KEY UPDATE is what the completion UPDATE takes anyway, and it doesn't
// block foreign-key checks. Lock order (TDD §2): the Task row, then this, then the dependents.
// Expects exactly 1 row. $1 = Task id.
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

var (
	// errInvalidEvaluationInput is wrapped by evaluateOnSuccess's argument errors (nil ds, empty Task
	// id), which are returned before any Datastore call.
	errInvalidEvaluationInput = errors.New("worker: DAG evaluation: invalid input")
	// errUnexpectedEvaluationRowCount is wrapped when a statement's count is out of range: the Workflow
	// lock must return exactly 1 row and the completion at most 1.
	errUnexpectedEvaluationRowCount = errors.New("worker: DAG evaluation: unexpected row count")
)

// evaluationDatastore is ExecContext alone, all the evaluator calls. Production passes the success
// commit's *sql.Tx, which is what puts the evaluation inside that transaction; tests can pass a
// plain fake with no SQL driver.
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
