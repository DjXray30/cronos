package task

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var (
	// ErrNotFound reports that no Task has the requested ID.
	ErrNotFound = errors.New("task not found")

	// ErrStateConflict reports that the Task exists but is no longer in the expected "from" state.
	ErrStateConflict = errors.New("task state conflict")

	// ErrLeaseBoundTransition reports an attempted transition from/to Claimed,
	// which only the Lease-aware claim, commit and reaper operations may perform.
	ErrLeaseBoundTransition = errors.New("lease-bound transition")
)

// DatastoreHandle is the pool (*sql.DB) or
// an open read-committed transaction (*sql.Tx) that Transition runs on.
type DatastoreHandle interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Task is one row of the tasks table.
//
// LeaseToken and WorkerID are internal credentials, so map Task to your own response type and never serialize it directly.
// That is why it has no json tags.
// Nil pointer fields mean NULL.
type Task struct {
	ID         string
	WorkflowID string
	// Name is the Client-assigned Task ID.
	Name    string
	Payload json.RawMessage
	// ResultPayload is nil when absent. A stored JSON null is the non-nil "null".
	ResultPayload  json.RawMessage
	State          State
	WorkerID       *string
	LeaseToken     *string
	ExpiresAt      *time.Time
	NextEligibleAt *time.Time
	AttemptCount   int
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// Store changes Task State in the Datastore.
// The zero value is ready to use and safe for concurrent use.
type Store struct{}

// transitionSQL does the compare-and-set state change, notifies task_eligible when $4 is true,
// returns (applied, exists, modified).
// In one statement, so Transition can tell not-found from a conflict without a second round trip.
const transitionSQL = `WITH updated AS (
    UPDATE tasks
    SET state = $3, updated_at = NOW()
    WHERE id = $1 AND state = $2
    RETURNING id
), notified AS (
    SELECT pg_notify('task_eligible', id::text) FROM updated WHERE $4::boolean
)
SELECT EXISTS (SELECT 1 FROM updated),
       EXISTS (SELECT 1 FROM tasks WHERE id = $1),
       (SELECT count(*) FROM notified) -- forces evaluation of notified, which PostgreSQL skips if unreferenced
`

// Transition moves Task taskID from state "from" to state "to" if it is still in "from".
// Prefer to call it in the same transaction as the prerequisite's lease-revalidated terminal write.
// On the pool, any failure after the statement ran (including cancellation, connection loss, or another
// driver error) leaves the outcome unknown and may mean the change was committed anyway.
// Retry the same from->to on a fresh context, or re-read the Task, and never drop an unresolved error.
func (Store) Transition(ctx context.Context, h DatastoreHandle, taskID string, from, to State) error {
	if err := ValidateTransition(from, to); err != nil {
		return fmt.Errorf("task store: transition: %w", err)
	}
	if from == StateClaimed || to == StateClaimed {
		return fmt.Errorf("task store: transition: from %q to %q: %w", from, to, ErrLeaseBoundTransition)
	}

	rows, err := h.QueryContext(ctx, transitionSQL, taskID, string(from), string(to), to == StateEligible)
	if err != nil {
		return wrapDatastoreError(ctx, err)
	}
	defer func() {
		_ = rows.Close() // For safety. The Close below this reports errors.
	}()

	applied, exists, err := readTransitionResult(rows)
	if err != nil {
		return wrapDatastoreError(ctx, err)
	}
	if err := rows.Close(); err != nil {
		return wrapDatastoreError(ctx, err)
	}

	if err := transitionOutcome(applied, exists); err != nil {
		return fmt.Errorf("task store: transition: task %q: %w", taskID, err)
	}
	return nil
}

// promoteTasksWithoutPrerequisitesSQL moves every Pending ($2) Task of Workflow $1 that is no
// edge's dependent to Eligible ($3), queues one task_eligible notification per moved Task and
// returns their IDs, in one round trip for any number of Tasks. PostgreSQL delivers the
// notifications only if the transaction commits. Selecting from notified makes PostgreSQL run
// it; an unreferenced CTE would be skipped. States are parameters so state.go stays the one
// source of their names.
const promoteTasksWithoutPrerequisitesSQL = `WITH promoted AS (
    UPDATE tasks t
    SET state = $3, updated_at = NOW()
    WHERE t.workflow_id = $1 AND t.state = $2
      AND NOT EXISTS (SELECT 1 FROM task_edges e WHERE e.dependent_id = t.id)
    RETURNING t.id
), notified AS (
    SELECT id, pg_notify('task_eligible', id::text) FROM promoted
)
SELECT id FROM notified`

// PromoteTasksWithoutPrerequisites moves every Pending Task of workflowID that has no
// prerequisites to Eligible, requests one task_eligible notification for each, and returns the
// moved IDs in no particular order (empty, not nil, if none moved). Run it in the transaction
// that inserted the Workflow, so the notifications are sent only if that transaction commits.
// Errors are prefixed "task store: promote:" and keep ctx.Err() matchable.
func (Store) PromoteTasksWithoutPrerequisites(ctx context.Context, h DatastoreHandle, workflowID string) ([]string, error) {
	rows, err := h.QueryContext(ctx, promoteTasksWithoutPrerequisitesSQL, workflowID, string(StatePending), string(StateEligible))
	if err != nil {
		return nil, wrapDatastoreErrorAs(ctx, "promote", err)
	}
	// Closes the rows on an early return, such as a Scan error. After a full iteration database/sql
	// has already closed them and reports any Close error through rows.Err below, so this Close
	// has nothing to add.
	defer func() {
		_ = rows.Close()
	}()

	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, wrapDatastoreErrorAs(ctx, "promote", fmt.Errorf("scan: %w", err))
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapDatastoreErrorAs(ctx, "promote", fmt.Errorf("rows: %w", err))
	}
	return ids, nil
}

// errUnexpectedResult points to a Datastore failure (driver bug, faulty test fake, ...).
var errUnexpectedResult = errors.New("transition statement did not return exactly one row")

// readTransitionResult scans a single row of transitionSQL.
// A missing or second row, a Scan error, or an error reported after rows are exhausted is returned.
// After Next returns false, database/sql has closed the rows and reports a
// driver Close error through Rows.Err, so every error of the result set is checked
// here, and the explicit Close in Transition then returns nil.
func readTransitionResult(rows *sql.Rows) (applied, exists bool, err error) {
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return false, false, fmt.Errorf("rows: %w", err)
		}
		return false, false, fmt.Errorf("no row: %w", errUnexpectedResult)
	}
	var notified int64
	if err := rows.Scan(&applied, &exists, &notified); err != nil {
		return false, false, fmt.Errorf("scan: %w", err)
	}
	if rows.Next() {
		return false, false, fmt.Errorf("second row: %w", errUnexpectedResult)
	}
	if err := rows.Err(); err != nil {
		return false, false, fmt.Errorf("rows: %w", err)
	}
	return applied, exists, nil
}

// transitionOutcome maps the result of transitionSQL to an error.
func transitionOutcome(applied, taskExists bool) error {
	if applied {
		return nil
	}
	if !taskExists {
		return ErrNotFound
	}
	return ErrStateConflict
}

// wrapDatastoreError is wrapDatastoreErrorAs with op "transition", keeping the signature and
// messages Transition relies on.
func wrapDatastoreError(ctx context.Context, err error) error {
	return wrapDatastoreErrorAs(ctx, "transition", err)
}

// wrapDatastoreErrorAs wraps err, which must be non-nil, as "task store: <op>: ...". If ctx has
// ended and err doesn't already match ctx.Err(), it wraps both, because database/sql may report
// another error, such as sql.ErrTxDone, for a cancelled or expired context. Transition and
// PromoteTasksWithoutPrerequisites share it.
func wrapDatastoreErrorAs(ctx context.Context, op string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return fmt.Errorf("task store: %s: %w: %w", op, ctxErr, err)
	}
	return fmt.Errorf("task store: %s: %w", op, err)
}
