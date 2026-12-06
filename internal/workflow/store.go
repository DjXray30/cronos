package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"cronos/internal/task"
)

// Status is the Workflow Status stored in workflows.status. Reads return the
// stored value without checking that it is one of the constants below.
type Status string

const (
	// StatusPending marks an unfinished Workflow, whether or not any of its Tasks
	// have started. New Workflows get it from the column default.
	StatusPending Status = "Pending"

	// StatusSucceeded is the final status of a Workflow whose Tasks all succeeded.
	StatusSucceeded Status = "Succeeded"

	// StatusFailed is the final status of a Workflow with a Failed Task.
	StatusFailed Status = "Failed"
)

// Store methods wrap these errors, so match them with errors.Is.
var (
	// ErrNotFound is returned by GetByID and GetByIdempotencyKey when no
	// Workflow matches. A malformed UUID causes a Datastore error instead.
	ErrNotFound = errors.New("workflow not found")

	// ErrDuplicateIdempotencyKey is returned by Insert when the idempotency key
	// is already taken, even if the existing Workflow has different Tasks.
	// Nothing is written, and a caller-owned transaction remains usable,
	// for example: to fetch that Workflow with GetByIdempotencyKey.
	// On a retry, it may mean an earlier attempt committed.
	ErrDuplicateIdempotencyKey = errors.New("duplicate idempotency key")

	// ErrInvalidInput is returned by Insert, before it uses the Datastore, for
	// an empty Task list, duplicate Task IDs, unknown or repeated prerequisites,
	// or unstorable Task IDs or payloads.
	// Graph structure errors also match ErrInvalidGraph.
	// Cycles, depth, and maximum Task count are not checked (see ValidateGraph),
	// and a malformed IdempotencyKey causes a Datastore error instead.
	ErrInvalidInput = errors.New("invalid input")
)

// DatastoreHandle is what Store methods run on: a *sql.DB, a *sql.Conn or an
// open *sql.Tx.
//
// If the handle has a BeginTx method, Insert runs in its own transaction.
// Otherwise, Insert assumes the caller owns an open transaction and neither
// commits nor rolls it back. A wrapper around a pool or connection must
// therefore expose BeginTx.
//
// A caller's transaction must be read committed. Reads outside a transaction
// assume the Datastore's default isolation level is read committed too.
type DatastoreHandle interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// transactionStarter matches handles such as *sql.DB and *sql.Conn, on which
// Insert begins its own transaction. A handle that doesn't match, such as
// *sql.Tx, is assumed to be the caller's open transaction (see DatastoreHandle).
type transactionStarter interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// NewTask is one Task of a Workflow to insert.
// Insert returns ErrInvalidInput if its ID or Payload cannot be stored.
type NewTask struct {
	// TaskDefinition.ID becomes the Task's name (tasks.name, read back as task.Task.Name),
	// not task.Task.ID, which is generated on insert. It must be unique within the Workflow.
	// Prerequisites refer to Tasks in the same Workflow by this ID and are stored as task_edges rows.
	TaskDefinition

	// Payload is optional JSON. If its length is 0, {} is stored; JSON null remains null.
	// Because it is stored as jsonb, the returned bytes may differ:
	// whitespace, key order and duplicate keys are not preserved.
	Payload json.RawMessage
}

// NewWorkflow is the input to Store.Insert. Check its task graph with ValidateGraph
// first: Insert does not check for cycles, depth, or maximum Task count.
type NewWorkflow struct {
	// IdempotencyKey identifies this submission; reuse it on retries to avoid creating a second Workflow.
	// Validate it as UUID text first: Insert reports a malformed key as a Datastore error, not ErrInvalidInput.
	IdempotencyKey string
	// Tasks must not be empty.
	Tasks []NewTask
}

// Workflow is a snapshot of a stored Workflow and all of its Tasks, without their Task edges.
//
// Do not serialize it directly for a Client: its Tasks hold internal-only Lease fields.
// Map it to a separate response type.
// The lack of json tags is deliberate.
type Workflow struct {
	ID             string
	IdempotencyKey string
	Status         Status
	CreatedAt      time.Time
	UpdatedAt      time.Time
	// Tasks are ordered by created_at, then name in code-point order,
	// which may differ from submission order.
	Tasks []task.Task
}

// Store inserts and reads Workflows and their Tasks.
// Each method runs on the DatastoreHandle passed to it, so callers can use a pool
// or join their own transaction (see DatastoreHandle for the rules).
// The zero value is ready to use and safe for concurrent use.
type Store struct{}

// workflowColumns is the select list shared by the insert and both reads.
// Its order must match the Scan call in scanWorkflow.
const workflowColumns = `w.id, w.idempotency_key, w.status, w.created_at, w.updated_at, ` +
	`t.id, t.workflow_id, t.name, t.payload, t.result_payload, t.state, t.worker_id, ` +
	`t.lease_token, t.expires_at, t.next_eligible_at, t.attempt_count, t.created_at, t.updated_at`

// taskOrder gives the insert and both reads the same Task order.
// Tasks inserted together share created_at, so they sort by name (unique within a Workflow),
// not submission order. COLLATE "C" compares names byte by byte (code-point order in UTF-8),
// whatever the database locale.
const taskOrder = `ORDER BY t.created_at, t.name COLLATE "C"`

// insertWorkflowSQL inserts a Workflow with its Tasks and edges, and returns the stored Workflow and Tasks.
// Array parameters let this single statement handle
// any number of Tasks and edges without extra round trips or parameters.
//
// A duplicate idempotency key inserts nothing and returns zero rows.
// ON CONFLICT DO NOTHING avoids an error that would abort a caller's transaction.
//
// Edges refer to Tasks by name, which is unique within a Workflow, because Task IDs are generated here.
// PostgreSQL runs inserted_edges even though nothing reads it, as it does all data-modifying CTEs.
const insertWorkflowSQL = `WITH inserted_workflow AS (
    INSERT INTO workflows (idempotency_key)
    VALUES ($1)
    ON CONFLICT (idempotency_key) DO NOTHING
    RETURNING id, idempotency_key, status, created_at, updated_at
), inserted_tasks AS (
    INSERT INTO tasks (workflow_id, name, payload)
    SELECT w.id, s.name, s.payload::jsonb
    FROM inserted_workflow w
    CROSS JOIN unnest($2::text[], $3::text[]) WITH ORDINALITY AS s(name, payload, ord)
    ORDER BY s.ord
    RETURNING id, workflow_id, name, payload, result_payload, state, worker_id,
              lease_token, expires_at, next_eligible_at, attempt_count, created_at, updated_at
), inserted_edges AS (
    INSERT INTO task_edges (prereq_id, dependent_id)
    SELECT p.id, d.id
    FROM unnest($4::text[], $5::text[]) AS e(prereq_name, dependent_name)
    JOIN inserted_tasks p ON p.name = e.prereq_name
    JOIN inserted_tasks d ON d.name = e.dependent_name
)
SELECT ` + workflowColumns + `
FROM inserted_workflow w
LEFT JOIN inserted_tasks t ON TRUE
` + taskOrder

// selectWorkflowByKeySQL reads a Workflow and its Tasks by idempotency key.
// Keep it as one statement: under read committed, separate queries could see
// different commits and return a Workflow that disagrees with its Tasks.
// The LEFT JOIN ensures a Workflow with no Tasks is still found.
const selectWorkflowByKeySQL = `SELECT ` + workflowColumns + `
FROM workflows w
LEFT JOIN tasks t ON t.workflow_id = w.id
WHERE w.idempotency_key = $1
` + taskOrder

// selectWorkflowByIDSQL is like selectWorkflowByKeySQL, but looks up by Workflow ID.
// Keep it as one statement with a LEFT JOIN, for the reasons given there.
const selectWorkflowByIDSQL = `SELECT ` + workflowColumns + `
FROM workflows w
LEFT JOIN tasks t ON t.workflow_id = w.id
WHERE w.id = $1
` + taskOrder

// Insert atomically stores a new Workflow, its Tasks and their Task edges, and
// returns the stored Workflow and Tasks.
//
// Run ValidateGraph first because Insert does not check for cycles, depth or max Task count.
// Input that Insert rejects with ErrInvalidInput never reaches h.
// An existing idempotency key returns ErrDuplicateIdempotencyKey, writes nothing and
// leaves a caller's transaction usable.
//
// If h has a BeginTx method, Insert uses and commits its own read-committed transaction.
// Otherwise, h must be the caller's open read-committed transaction, which Insert
// never commits or rolls back.
// The caller must roll it back after a Datastore failure or cancellation.
// If the caller's own COMMIT fails ambiguously, re-run the whole transaction with the same key.
//
// With a BeginTx handle, any error other than ErrInvalidInput or ErrDuplicateIdempotencyKey
// may mean the Workflow was committed anyway, for example if the connection drops during COMMIT.
// To resolve this, retry a limited number of times with the same input and a fresh context.
// If a retry returns ErrDuplicateIdempotencyKey, the key is already stored: fetch its
// Workflow with GetByIdempotencyKey.
// If the outcome is still unclear, report it as unknown, never as "not created".
func (Store) Insert(ctx context.Context, h DatastoreHandle, in NewWorkflow) (_ Workflow, err error) {
	names, payloads, prereqNames, dependentNames, err := checkInsertInput(in)
	if err != nil {
		return Workflow{}, err
	}
	args := []any{in.IdempotencyKey, names, payloads, prereqNames, dependentNames}

	starter, ownsTransaction := h.(transactionStarter)
	if !ownsTransaction {
		return insertOn(ctx, h, args...)
	}

	tx, err := starter.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Workflow{}, wrapDatastoreError(ctx, "insert", err)
	}
	defer func() {
		// ErrTxDone is expected: database/sql returns it after any Commit call,
		// even a failed one, and after it rolls back on cancellation.
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			err = errors.Join(err, fmt.Errorf("workflow store: insert: rollback: %w", rbErr))
		}
	}()

	wf, err := insertOn(ctx, tx, args...)
	if err != nil {
		return Workflow{}, err
	}
	if commitErr := tx.Commit(); commitErr != nil {
		return Workflow{}, wrapDatastoreError(ctx, "insert: commit", commitErr)
	}
	return wf, nil
}

// GetByID returns the Workflow with the given ID and all of its Tasks,
// read from a single snapshot so they are consistent with each other.
// It returns ErrNotFound if the Workflow does not exist.
//
// id must be UUID text. A malformed id causes a Datastore error, not ErrNotFound,
// so validate untrusted input first.
func (Store) GetByID(ctx context.Context, h DatastoreHandle, id string) (Workflow, error) {
	return getWorkflow(ctx, h, "get by id", selectWorkflowByIDSQL, id)
}

// GetByIdempotencyKey returns the Workflow with the given idempotency key and
// all of its Tasks, read from a single snapshot so they are consistent with each other.
// It returns ErrNotFound if no Workflow has that key.
//
// Use it to fetch the existing Workflow after Insert returns ErrDuplicateIdempotencyKey,
// even within the same caller transaction. That Workflow's Tasks may differ from those just submitted.
//
// key must be UUID text. A malformed key causes a Datastore error, not ErrNotFound,
// so validate untrusted input first.
func (Store) GetByIdempotencyKey(ctx context.Context, h DatastoreHandle, key string) (Workflow, error) {
	return getWorkflow(ctx, h, "get by idempotency key", selectWorkflowByKeySQL, key)
}

// getWorkflow is the read path shared by GetByID and GetByIdempotencyKey.
// query must select workflowColumns and match at most one Workflow, because scanWorkflow combines
// all rows into one. If nothing matches, the error wraps ErrNotFound.
func getWorkflow(ctx context.Context, h DatastoreHandle, op, query, arg string) (Workflow, error) {
	rows, err := h.QueryContext(ctx, query, arg)
	if err != nil {
		return Workflow{}, wrapDatastoreError(ctx, op, err)
	}
	defer rows.Close()

	wf, found, err := scanWorkflow(rows)
	if err != nil {
		return Workflow{}, wrapDatastoreError(ctx, op, err)
	}
	if !found {
		return Workflow{}, fmt.Errorf("workflow store: %s: %q: %w", op, arg, ErrNotFound)
	}
	return wf, nil
}

// checkInsertInput checks in.Tasks up front, because a Datastore error would abort a caller's transaction.
// It returns the array arguments for insertWorkflowSQL: names[i] and payloads[i] belong to in.Tasks[i],
// and prereqNames[k] and dependentNames[k] together describe one edge.
//
// Errors wrap ErrInvalidInput; graph structure errors also wrap ErrInvalidGraph.
// It does not check IdempotencyKey, cycles, depth or maximum Task count (see ValidateGraph).
func checkInsertInput(in NewWorkflow) (names, payloads, prereqNames, dependentNames []string, err error) {
	defs := make([]TaskDefinition, len(in.Tasks))
	for i := range in.Tasks {
		defs[i] = in.Tasks[i].TaskDefinition
	}
	prereqs, err := buildPrerequisiteGraph(defs)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("workflow store: insert: %w: %w", ErrInvalidInput, err)
	}

	names = make([]string, len(in.Tasks))
	payloads = make([]string, len(in.Tasks))
	edgeCount := 0
	for i := range in.Tasks {
		t := &in.Tasks[i]
		if err := checkIdentifier(t.ID); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("workflow store: insert: task %q: %w: %w", t.ID, ErrInvalidInput, err)
		}
		names[i] = t.ID
		if len(t.Payload) == 0 {
			payloads[i] = "{}"
		} else {
			if err := checkPayload(t.Payload); err != nil {
				return nil, nil, nil, nil, fmt.Errorf("workflow store: insert: task %q: %w: %w", t.ID, ErrInvalidInput, err)
			}
			payloads[i] = string(t.Payload)
		}
		edgeCount += len(prereqs[i])
	}

	prereqNames = make([]string, 0, edgeCount)
	dependentNames = make([]string, 0, edgeCount)
	for i := range prereqs {
		for _, j := range prereqs[i] {
			prereqNames = append(prereqNames, names[j])
			dependentNames = append(dependentNames, names[i])
		}
	}
	return names, payloads, prereqNames, dependentNames, nil
}

// insertOn runs insertWorkflowSQL on q and returns the new Workflow.
// args are the idempotency key followed by checkInsertInput's slices, in return order.
//
// No rows means the key is already taken (ErrDuplicateIdempotencyKey). A new Workflow always
// produces at least one row, even with no Tasks, because the final SELECT uses a LEFT JOIN.
func insertOn(ctx context.Context, q DatastoreHandle, args ...any) (Workflow, error) {
	rows, err := q.QueryContext(ctx, insertWorkflowSQL, args...)
	if err != nil {
		return Workflow{}, wrapDatastoreError(ctx, "insert", err)
	}
	defer rows.Close()

	wf, found, err := scanWorkflow(rows)
	if err != nil {
		return Workflow{}, wrapDatastoreError(ctx, "insert", err)
	}
	if !found {
		return Workflow{}, fmt.Errorf("workflow store: insert: %w", ErrDuplicateIdempotencyKey)
	}
	return wf, nil
}

// taskRow receives the task columns of one LEFT JOIN result row.
// A Workflow with no Tasks has NULL in all of them, so even NOT NULL columns need nullable targets.
// Keep the payloads as []byte: database/sql cannot scan NULL into *json.RawMessage.
type taskRow struct {
	id, workflowID, name, state *string
	payload, resultPayload      []byte
	workerID, leaseToken        *string
	expiresAt, nextEligibleAt   *time.Time
	attemptCount                *int
	createdAt, updatedAt        *time.Time
}

// scanWorkflow combines rows of workflowColumns, one per Task, into a single Workflow.
// All rows must belong to the same Workflow; this is not checked.
// A Workflow with no Tasks yields one row with a NULL task ID, which adds no Task.
// It returns false, with a nil error, if there are no rows. The caller must close rows.
func scanWorkflow(rows *sql.Rows) (Workflow, bool, error) {
	var wf Workflow
	found := false
	for rows.Next() {
		var status string
		var tr taskRow
		if err := rows.Scan(
			&wf.ID, &wf.IdempotencyKey, &status, &wf.CreatedAt, &wf.UpdatedAt,
			&tr.id, &tr.workflowID, &tr.name, &tr.payload, &tr.resultPayload, &tr.state, &tr.workerID,
			&tr.leaseToken, &tr.expiresAt, &tr.nextEligibleAt, &tr.attemptCount, &tr.createdAt, &tr.updatedAt,
		); err != nil {
			return Workflow{}, false, fmt.Errorf("scan: %w", err)
		}
		wf.Status = Status(status)
		found = true
		if tr.id != nil {
			wf.Tasks = append(wf.Tasks, tr.toTask())
		}
	}
	if err := rows.Err(); err != nil {
		return Workflow{}, false, fmt.Errorf("rows: %w", err)
	}
	return wf, found, nil
}

// toTask converts a row that holds a Task, so tr.id must be non-nil.
// The other NOT NULL task columns then have values too.
// A SQL NULL result_payload becomes a nil ResultPayload, while a JSON null is kept as the bytes "null".
func (tr *taskRow) toTask() task.Task {
	t := task.Task{
		ID:             deref(tr.id),
		WorkflowID:     deref(tr.workflowID),
		Name:           deref(tr.name),
		Payload:        json.RawMessage(tr.payload),
		ResultPayload:  json.RawMessage(tr.resultPayload),
		State:          task.State(deref(tr.state)),
		WorkerID:       tr.workerID,
		LeaseToken:     tr.leaseToken,
		ExpiresAt:      tr.expiresAt,
		NextEligibleAt: tr.nextEligibleAt,
		AttemptCount:   deref(tr.attemptCount),
		CreatedAt:      deref(tr.createdAt),
		UpdatedAt:      deref(tr.updatedAt),
	}
	return t
}

// deref returns *p, or the zero value if p is nil.
// toTask uses it for NOT NULL task columns that are scanned into pointers only because
// the LEFT JOIN can return NULL for them.
func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}

// wrapDatastoreError wraps err, which must be non-nil, as "workflow store: <op>: ...", keeping
// ctx.Err() matchable (see wrapWithContextError).
func wrapDatastoreError(ctx context.Context, op string, err error) error {
	return wrapWithContextError(ctx, "workflow store: "+op, err)
}

// wrapWithContextError wraps err, which must be non-nil, with prefix. If ctx has ended and err
// doesn't already match ctx.Err(), it wraps both, because database/sql may report another error,
// such as sql.ErrTxDone, for a cancelled or expired context. Store and Service.create share it.
func wrapWithContextError(ctx context.Context, prefix string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return fmt.Errorf("%s: %w: %w", prefix, ctxErr, err)
	}
	return fmt.Errorf("%s: %w", prefix, err)
}
