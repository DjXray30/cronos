package workflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"cronos/internal/task"
)

// ErrPayloadTooLarge is the kind of a *ValidationError for a Task payload over maxPayloadBytes.
// Match it with errors.Is.
var ErrPayloadTooLarge = errors.New("payload too large")

// maxPayloadBytes is the largest Task payload accepted (256 KiB, inclusive), measured on its raw
// bytes as submitted rather than on the stored jsonb (SRS FR-26). An absent payload counts as 0.
const maxPayloadBytes = 262_144

// ValidationError reports a new-key submission rejected before anything was written: a definite
// "not created", unlike other Submit errors. Reason is safe to send to the Client. Unwrap returns
// the kind for errors.Is: ErrMaxNodeCountExceeded, ErrInvalidGraph, ErrCycleDetected,
// ErrMaxDepthExceeded, ErrPayloadTooLarge or ErrInvalidInput.
type ValidationError struct {
	// Reason describes the first failed check for the Client. It quotes Task IDs with %q, which may be
	// long enough to need capping, and never includes payload content. Graph failures use the
	// validator's message unchanged.
	Reason string
	kind   error
}

// Error returns Reason with a "workflow service" prefix, for logs. Send Reason, not this, to
// Clients.
func (e *ValidationError) Error() string {
	return "workflow service: submission rejected: " + e.Reason
}

// Unwrap returns the failure kind, so errors.Is(err, ErrCycleDetected) and the like work through
// the ValidationError. For graph failures it is the validator's error, which wraps the sentinel.
func (e *ValidationError) Unwrap() error {
	return e.kind
}

// Datastore is the pool a Service runs its key lookup on and opens its read-committed
// transactions from. *sql.DB satisfies it; it is an interface so tests can supply a fake.
type Datastore interface {
	DatastoreHandle
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

var _ Datastore = (*sql.DB)(nil)

// workflowStore is the part of Store that Service uses, so tests can replace it. Both methods take
// the handle to run on: given the *sql.Tx, Insert joins that transaction and leaves the commit to
// the caller.
type workflowStore interface {
	Insert(ctx context.Context, h DatastoreHandle, in NewWorkflow) (Workflow, error)
	GetByIdempotencyKey(ctx context.Context, h DatastoreHandle, key string) (Workflow, error)
}

// eligibilityPromoter is the part of task.Store that Service uses, so tests can replace it.
// It must run on the insert's transaction, so promotions and their notifications commit or roll
// back with the Workflow.
type eligibilityPromoter interface {
	PromoteTasksWithoutPrerequisites(ctx context.Context, h task.DatastoreHandle, workflowID string) ([]string, error)
}

// Service creates Workflows from Client submissions. It holds no mutable state and is safe for
// concurrent use. Build it with NewService; the zero value has no Datastore.
type Service struct {
	db        Datastore
	workflows workflowStore
	tasks     eligibilityPromoter
}

// NewService returns a Service using the S-09 Workflow and Task stores on db, the pool each
// submission opens its transaction on.
func NewService(db Datastore) *Service {
	return &Service{db: db, workflows: Store{}, tasks: task.Store{}}
}

// Submit returns the Workflow stored under in.IdempotencyKey, creating it if the key is new.
// created is true only when this call committed the Workflow.
//
// The key is looked up first: a stored key returns its current Workflow without validating in or
// writing anything. For a new key, in is validated without touching the Datastore, and a failure
// is returned as a *ValidationError with nothing written. Otherwise create stores it in one
// transaction; if a concurrent request takes the key first, its Workflow is returned with
// created false.
//
// in.IdempotencyKey must already be canonical UUID text; it is not re-checked, and a malformed
// key fails as a Datastore error. Any other error is wrapped with "workflow service: submit:",
// with store sentinels and ctx.Err() still matchable by errors.Is. An error from COMMIT may mean
// the Workflow was stored anyway, so callers report any such error as outcome unknown and retry
// with the same key.
func (s *Service) Submit(ctx context.Context, in NewWorkflow) (wf Workflow, created bool, err error) {
	wf, err = s.workflows.GetByIdempotencyKey(ctx, s.db, in.IdempotencyKey)
	switch {
	case err == nil:
		return wf, false, nil
	case !errors.Is(err, ErrNotFound):
		return Workflow{}, false, fmt.Errorf("workflow service: submit: %w", err)
	}

	if err := validateSubmission(in); err != nil {
		return Workflow{}, false, err
	}
	return s.create(ctx, in)
}

// create inserts in, promotes its Tasks without prerequisites and commits, all in one
// read-committed transaction, so the rows and their task_eligible notifications appear together
// or not at all. If a concurrent request took the key first, Insert writes nothing and leaves the
// transaction usable; the winner is read in it (read committed sees its committed rows) and
// returned with created false. BeginTx and Commit errors go through wrapWithContextError because
// database/sql may report sql.ErrTxDone rather than the context error after cancellation.
func (s *Service) create(ctx context.Context, in NewWorkflow) (_ Workflow, created bool, err error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Workflow{}, false, wrapWithContextError(ctx, "workflow service: submit: begin", err)
	}
	defer func() {
		// Roll back on every return; after a successful Commit this is a no-op. sql.ErrTxDone is expected
		// after any Commit call, even a failed one, and after database/sql has rolled back on
		// cancellation. Any other rollback error is joined into err, not dropped.
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			err = errors.Join(err, fmt.Errorf("workflow service: submit: rollback: %w", rbErr))
		}
	}()

	wf, err := s.workflows.Insert(ctx, tx, in)
	if errors.Is(err, ErrDuplicateIdempotencyKey) {
		winner, getErr := s.workflows.GetByIdempotencyKey(ctx, tx, in.IdempotencyKey)
		if getErr != nil {
			return Workflow{}, false, fmt.Errorf("workflow service: submit: %w", getErr)
		}
		return winner, false, nil
	}
	if err != nil {
		return Workflow{}, false, fmt.Errorf("workflow service: submit: %w", err)
	}

	ids, err := s.tasks.PromoteTasksWithoutPrerequisites(ctx, tx, wf.ID)
	if err != nil {
		return Workflow{}, false, fmt.Errorf("workflow service: submit: %w", err)
	}
	markEligible(&wf, ids)

	if err := tx.Commit(); err != nil {
		return Workflow{}, false, wrapWithContextError(ctx, "workflow service: submit: commit", err)
	}
	return wf, true, nil
}

// markEligible sets State to Eligible on the Tasks of wf whose IDs are in ids, so wf matches the
// stored rows without a re-read. updated_at needs no patch: NOW() is fixed at transaction start,
// so promotion wrote the value Insert already returned.
func markEligible(wf *Workflow, ids []string) {
	promoted := make(map[string]bool, len(ids))
	for _, id := range ids {
		promoted[id] = true
	}
	for i := range wf.Tasks {
		if promoted[wf.Tasks[i].ID] {
			wf.Tasks[i].State = task.StateEligible
		}
	}
}

// validateSubmission runs the new-key checks in FR-010 order and returns the first failure as a
// *ValidationError: the S-08 graph checks, then payload size over every Task, then storability
// over every Task (identifier, then payload). The order decides which error the Client sees.
// It never touches the Datastore. Insert repeats the storability checks, but catching them here
// gives a Client-safe Reason and the right kind.
func validateSubmission(in NewWorkflow) error {
	defs := make([]TaskDefinition, len(in.Tasks))
	for i := range in.Tasks {
		defs[i] = in.Tasks[i].TaskDefinition
	}
	if err := ValidateGraph(defs); err != nil {
		return &ValidationError{Reason: err.Error(), kind: err}
	}

	// Check size over every Task before any storability check, so an oversized payload on a later
	// Task wins over an unstorable identifier on an earlier one. Keep the passes separate.
	for i := range in.Tasks {
		if n := len(in.Tasks[i].Payload); n > maxPayloadBytes {
			return &ValidationError{
				Reason: fmt.Sprintf("task %q: payload is %d bytes, exceeding the limit of %d", in.Tasks[i].ID, n, maxPayloadBytes),
				kind:   ErrPayloadTooLarge,
			}
		}
	}

	for i := range in.Tasks {
		t := &in.Tasks[i]
		if err := checkIdentifier(t.ID); err != nil {
			return &ValidationError{Reason: fmt.Sprintf("task %q: %v", t.ID, err), kind: ErrInvalidInput}
		}
		if len(t.Payload) > 0 {
			if err := checkPayload(t.Payload); err != nil {
				return &ValidationError{Reason: fmt.Sprintf("task %q: %v", t.ID, err), kind: ErrInvalidInput}
			}
		}
	}
	return nil
}
