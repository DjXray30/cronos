package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"cronos/internal/task"
)

const submitKey = "123e4567-e89b-12d3-a456-426614174000"

// errRollbackFailed is the scripted driver's rollback error.
var errRollbackFailed = errors.New("rollback failed")

// getResult is one scripted GetByIdempotencyKey outcome.
type getResult struct {
	wf   Workflow
	err  error
	hook func()
}

// fakeWorkflowStore is a scripted workflowStore that records the handles it receives.
type fakeWorkflowStore struct {
	gets       []getResult
	getHandles []DatastoreHandle
	insertWF   Workflow
	insertErr  error
	inserts    int
	insertH    DatastoreHandle
}

func (s *fakeWorkflowStore) GetByIdempotencyKey(_ context.Context, h DatastoreHandle, _ string) (Workflow, error) {
	s.getHandles = append(s.getHandles, h)
	if len(s.gets) == 0 {
		return Workflow{}, errUnexpectedCall
	}
	r := s.gets[0]
	s.gets = s.gets[1:]
	if r.hook != nil {
		r.hook()
	}
	return r.wf, r.err
}

func (s *fakeWorkflowStore) Insert(_ context.Context, h DatastoreHandle, _ NewWorkflow) (Workflow, error) {
	s.inserts++
	s.insertH = h
	return s.insertWF, s.insertErr
}

// fakePromoter is a scripted eligibilityPromoter that records whether and how it was called.
type fakePromoter struct {
	ids    []string
	err    error
	hook   func()
	called bool
	h      task.DatastoreHandle
	wfID   string
}

func (p *fakePromoter) PromoteTasksWithoutPrerequisites(_ context.Context, h task.DatastoreHandle, workflowID string) ([]string, error) {
	p.called = true
	p.h = h
	p.wfID = workflowID
	if p.hook != nil {
		p.hook()
	}
	return p.ids, p.err
}

// promoterExpiredContext is a context that has no deadline until expire is called, after
// which it reports context.DeadlineExceeded. The fake promoter expires it, so the test
// reaches Commit on a context whose deadline has passed without using the wall clock.
// It implements AfterFunc, so contexts derived from it (such as the one database/sql keeps
// for a transaction) are cancelled synchronously inside expire, not by a background goroutine.
type promoterExpiredContext struct {
	done chan struct{}

	mu      sync.Mutex
	expired bool
	next    int
	funcs   map[int]func()
}

func newPromoterExpiredContext() *promoterExpiredContext {
	return &promoterExpiredContext{done: make(chan struct{}), funcs: map[int]func(){}}
}

func (c *promoterExpiredContext) expire() {
	c.mu.Lock()
	if c.expired {
		c.mu.Unlock()
		return
	}
	c.expired = true
	close(c.done)
	funcs := c.funcs
	c.funcs = nil
	c.mu.Unlock()
	for _, f := range funcs {
		f()
	}
}

// AfterFunc registers f to run when the context expires; the context package uses it to
// propagate cancellation to derived contexts.
func (c *promoterExpiredContext) AfterFunc(f func()) (stop func() bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.expired {
		go f()
		return func() bool { return false }
	}
	id := c.next
	c.next++
	c.funcs[id] = f
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if _, ok := c.funcs[id]; !ok {
			return false
		}
		delete(c.funcs, id)
		return true
	}
}

func (*promoterExpiredContext) Value(any) any { return nil }

func (*promoterExpiredContext) Deadline() (time.Time, bool) { return time.Time{}, false }

func (c *promoterExpiredContext) Done() <-chan struct{} { return c.done }

func (c *promoterExpiredContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// storedWorkflow is what the fake Insert returns: two Pending Tasks, A and B.
func storedWorkflow() Workflow {
	at := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	return Workflow{
		ID: "wf-1", IdempotencyKey: submitKey, Status: StatusPending, CreatedAt: at, UpdatedAt: at,
		Tasks: []task.Task{
			{ID: "id-a", WorkflowID: "wf-1", Name: "A", Payload: json.RawMessage(`{}`), State: task.StatePending, CreatedAt: at, UpdatedAt: at},
			{ID: "id-b", WorkflowID: "wf-1", Name: "B", Payload: json.RawMessage(`{}`), State: task.StatePending, CreatedAt: at, UpdatedAt: at},
		},
	}
}

// validInput is A and B, where B depends on A.
func validInput() NewWorkflow {
	return NewWorkflow{IdempotencyKey: submitKey, Tasks: []NewTask{
		{TaskDefinition: TaskDefinition{ID: "A"}, Payload: json.RawMessage(`{"url":"x"}`)},
		{TaskDefinition: TaskDefinition{ID: "B", Prerequisites: []string{"A"}}},
	}}
}

// newTestService returns a Service on the scripted driver with fresh fakes, whose lookup
// misses unless the caller replaces store.gets.
func newTestService(t *testing.T) (*Service, *fakeDB, *fakeWorkflowStore, *fakePromoter) {
	t.Helper()
	db, f := newFakeDB(t)
	store := &fakeWorkflowStore{
		gets:     []getResult{{err: fmt.Errorf("workflow store: get by idempotency key: %w", ErrNotFound)}},
		insertWF: storedWorkflow(),
	}
	promoter := &fakePromoter{ids: []string{"id-a"}}
	return &Service{db: db, workflows: store, tasks: promoter}, f, store, promoter
}

func isTx(h DatastoreHandle) bool {
	_, ok := h.(*sql.Tx)
	return ok
}

// --- US-1: new key ---

func TestSubmit_NewKey(t *testing.T) {
	svc, f, store, promoter := newTestService(t)

	wf, created, err := svc.Submit(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Submit() = %v", err)
	}
	if !created {
		t.Error("created = false, want true")
	}
	if len(store.getHandles) != 1 || isTx(store.getHandles[0]) || store.getHandles[0] != svc.db {
		t.Errorf("lookup handles = %v, want exactly one call on the pool", store.getHandles)
	}
	if store.inserts != 1 || !isTx(store.insertH) {
		t.Errorf("Insert calls = %d on %T, want 1 on *sql.Tx", store.inserts, store.insertH)
	}
	if !promoter.called || promoter.h != store.insertH || promoter.wfID != "wf-1" {
		t.Errorf("promoter called = %v on %v for %q, want the insert transaction and wf-1", promoter.called, promoter.h, promoter.wfID)
	}
	if begins, commits, _ := f.counts(); begins != 1 || commits != 1 {
		t.Errorf("begins, commits = %d, %d, want 1, 1", begins, commits)
	}

	want := storedWorkflow()
	want.Tasks[0].State = task.StateEligible
	if !reflect.DeepEqual(wf, want) {
		t.Errorf("Workflow = %+v,\nwant %+v", wf, want)
	}
}

// readCommittedDB wraps the scripted pool and records the options of BeginTx.
type readCommittedDB struct {
	*sql.DB
	opts *sql.TxOptions
}

func (d *readCommittedDB) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	d.opts = opts
	tx, err := d.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("readCommittedDB: %w", err)
	}
	return tx, nil
}

func TestSubmit_TransactionIsReadCommitted(t *testing.T) {
	svc, _, _, _ := newTestService(t)
	pool, ok := svc.db.(*sql.DB)
	if !ok {
		t.Fatalf("svc.db = %T, want *sql.DB", svc.db)
	}
	db := &readCommittedDB{DB: pool}
	svc.db = db

	if _, _, err := svc.Submit(context.Background(), validInput()); err != nil {
		t.Fatalf("Submit() = %v", err)
	}
	if db.opts == nil || db.opts.Isolation != sql.LevelReadCommitted {
		t.Errorf("BeginTx options = %+v, want read committed", db.opts)
	}
}

func TestSubmit_DatastoreErrors(t *testing.T) {
	cause := &fakeDatastoreError{msg: "connection reset"}
	tests := []struct {
		name          string
		setup         func(*fakeWorkflowStore, *fakePromoter)
		wantBegins    int
		wantRollbacks int
	}{
		{
			name:  "lookup error",
			setup: func(s *fakeWorkflowStore, _ *fakePromoter) { s.gets = []getResult{{err: cause}} },
		},
		{
			name:          "insert error",
			setup:         func(s *fakeWorkflowStore, _ *fakePromoter) { s.insertErr = cause },
			wantBegins:    1,
			wantRollbacks: 1,
		},
		{
			name:          "promote error",
			setup:         func(_ *fakeWorkflowStore, p *fakePromoter) { p.err = cause },
			wantBegins:    1,
			wantRollbacks: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc, f, store, promoter := newTestService(t)
			tt.setup(store, promoter)

			_, created, err := svc.Submit(context.Background(), validInput())

			if created || err == nil {
				t.Fatalf("Submit() = created %v, err %v; want an error", created, err)
			}
			if !strings.HasPrefix(err.Error(), "workflow service: submit: ") {
				t.Errorf("err = %q, want prefix %q", err, "workflow service: submit: ")
			}
			var fake *fakeDatastoreError
			if !errors.As(err, &fake) {
				t.Errorf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
			}
			if begins, commits, rollbacks := f.counts(); begins != tt.wantBegins || commits != 0 || rollbacks != tt.wantRollbacks {
				t.Errorf("begins, commits, rollbacks = %d, %d, %d, want %d, 0, %d", begins, commits, rollbacks, tt.wantBegins, tt.wantRollbacks)
			}
		})
	}
}

func TestSubmit_RollbackErrorIsJoined(t *testing.T) {
	svc, f, store, _ := newTestService(t)
	insertErr := &fakeDatastoreError{msg: "insert failed"}
	store.insertErr = insertErr
	f.rollbackErr = errRollbackFailed

	_, _, err := svc.Submit(context.Background(), validInput())

	if !errors.Is(err, insertErr) {
		t.Errorf("errors.Is(err, insertErr) = false; err = %v", err)
	}
	if !errors.Is(err, f.rollbackErr) || !strings.Contains(err.Error(), "workflow service: submit: rollback: rollback failed") {
		t.Errorf("err = %q, want the rollback error joined", err)
	}
}

func TestSubmit_CancelledBeforeCommit(t *testing.T) {
	svc, f, _, promoter := newTestService(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	promoter.hook = cancel

	_, created, err := svc.Submit(ctx, validInput())

	if created || !errors.Is(err, context.Canceled) {
		t.Fatalf("Submit() = created %v, err %v; want context.Canceled", created, err)
	}
	if !strings.HasPrefix(err.Error(), "workflow service: submit: commit") {
		t.Errorf("err = %q, want prefix %q", err, "workflow service: submit: commit")
	}
	if !promoter.called {
		t.Error("promoter was not invoked")
	}
	if begins, commits, _ := f.counts(); begins != 1 || commits != 0 {
		t.Errorf("begins, commits = %d, %d, want 1, 0", begins, commits)
	}
}

func TestSubmit_DeadlineBeforeCommit(t *testing.T) {
	svc, f, _, promoter := newTestService(t)
	ctx := newPromoterExpiredContext()
	promoter.hook = ctx.expire

	_, created, err := svc.Submit(ctx, validInput())

	if created || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Submit() = created %v, err %v; want context.DeadlineExceeded", created, err)
	}
	if !strings.HasPrefix(err.Error(), "workflow service: submit: commit") {
		t.Errorf("err = %q, want prefix %q", err, "workflow service: submit: commit")
	}
	if !promoter.called {
		t.Error("promoter was not invoked")
	}
	if begins, commits, _ := f.counts(); begins != 1 || commits != 0 {
		t.Errorf("begins, commits = %d, %d, want 1, 0", begins, commits)
	}
}

func TestSubmit_CancelledBeforeBegin(t *testing.T) {
	svc, f, store, _ := newTestService(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.gets[0].hook = cancel

	_, _, err := svc.Submit(ctx, validInput())

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if !strings.HasPrefix(err.Error(), "workflow service: submit: begin") {
		t.Errorf("err = %q, want prefix %q", err, "workflow service: submit: begin")
	}
	if begins, _, _ := f.counts(); begins != 0 {
		t.Errorf("begins = %d, want 0", begins)
	}
}

func TestSubmit_CommitErrorOnLiveContext(t *testing.T) {
	svc, f, _, _ := newTestService(t)
	f.commitErr = &fakeDatastoreError{msg: "commit failed"}

	_, created, err := svc.Submit(context.Background(), validInput())

	var fake *fakeDatastoreError
	if created || !errors.As(err, &fake) {
		t.Fatalf("Submit() = created %v, err %v; want the driver error", created, err)
	}
	if errors.Is(err, context.Canceled) {
		t.Errorf("errors.Is(err, context.Canceled) = true, want false")
	}
	if !strings.HasPrefix(err.Error(), "workflow service: submit: commit") {
		t.Errorf("err = %q, want prefix %q", err, "workflow service: submit: commit")
	}
}

// --- US-2: existing key ---

func TestSubmit_ExistingKey(t *testing.T) {
	cyclic := NewWorkflow{IdempotencyKey: submitKey, Tasks: []NewTask{
		{TaskDefinition: TaskDefinition{ID: "A", Prerequisites: []string{"B"}}, Payload: json.RawMessage(strings.Repeat(" ", maxPayloadBytes) + "1")},
		{TaskDefinition: TaskDefinition{ID: "B", Prerequisites: []string{"A"}}},
	}}
	for name, in := range map[string]NewWorkflow{"valid input": validInput(), "cyclic input with an oversized payload": cyclic} {
		t.Run(name, func(t *testing.T) {
			svc, f, store, promoter := newTestService(t)
			existing := storedWorkflow()
			store.gets = []getResult{{wf: existing}}

			wf, created, err := svc.Submit(context.Background(), in)

			if err != nil || created {
				t.Fatalf("Submit() = created %v, err %v; want the existing Workflow", created, err)
			}
			if !reflect.DeepEqual(wf, existing) {
				t.Errorf("Workflow = %+v, want %+v", wf, existing)
			}
			if begins, _, _ := f.counts(); begins != 0 {
				t.Errorf("begins = %d, want 0", begins)
			}
			if store.inserts != 0 || promoter.called {
				t.Errorf("Insert calls = %d, promoter called = %v; want neither", store.inserts, promoter.called)
			}
		})
	}
}

func TestSubmit_ConcurrentDuplicate(t *testing.T) {
	svc, f, store, promoter := newTestService(t)
	winner := storedWorkflow()
	winner.ID = "wf-winner"
	store.insertErr = fmt.Errorf("workflow store: insert: %w", ErrDuplicateIdempotencyKey)
	store.gets = append(store.gets, getResult{wf: winner})

	wf, created, err := svc.Submit(context.Background(), validInput())

	if err != nil || created {
		t.Fatalf("Submit() = created %v, err %v; want the winner", created, err)
	}
	if !reflect.DeepEqual(wf, winner) {
		t.Errorf("Workflow = %+v, want the winner %+v", wf, winner)
	}
	if len(store.getHandles) != 2 || !isTx(store.getHandles[1]) || store.getHandles[1] != store.insertH {
		t.Errorf("re-read handle = %v, want the insert transaction", store.getHandles)
	}
	if promoter.called {
		t.Error("promoter was called for a duplicate")
	}
	if begins, commits, rollbacks := f.counts(); begins != 1 || commits != 0 || rollbacks != 1 {
		t.Errorf("begins, commits, rollbacks = %d, %d, %d, want 1, 0, 1", begins, commits, rollbacks)
	}
}

func TestSubmit_ConcurrentDuplicateReReadError(t *testing.T) {
	svc, _, store, _ := newTestService(t)
	store.insertErr = fmt.Errorf("workflow store: insert: %w", ErrDuplicateIdempotencyKey)
	cause := &fakeDatastoreError{msg: "re-read failed"}
	store.gets = append(store.gets, getResult{err: cause})

	_, created, err := svc.Submit(context.Background(), validInput())

	if created || !errors.Is(err, cause) {
		t.Fatalf("Submit() = created %v, err %v; want the re-read error", created, err)
	}
	if !strings.HasPrefix(err.Error(), "workflow service: submit: ") {
		t.Errorf("err = %q, want prefix %q", err, "workflow service: submit: ")
	}
}

// --- US-3: validation ---

// tasksOf returns Tasks with the given ids and no prerequisites.
func tasksOf(ids ...string) []NewTask {
	out := make([]NewTask, len(ids))
	for i, id := range ids {
		out[i] = NewTask{TaskDefinition: TaskDefinition{ID: id}}
	}
	return out
}

func chain(n int) []NewTask {
	out := make([]NewTask, n)
	for i := range n {
		out[i] = NewTask{TaskDefinition: TaskDefinition{ID: fmt.Sprintf("c%d", i)}}
		if i > 0 {
			out[i].Prerequisites = []string{fmt.Sprintf("c%d", i-1)}
		}
	}
	return out
}

func manyTasks(n int) []NewTask {
	ids := make([]string, n)
	for i := range n {
		ids[i] = fmt.Sprintf("t%d", i)
	}
	return tasksOf(ids...)
}

// stringPayload is a JSON string of exactly n bytes.
func stringPayload(n int) json.RawMessage {
	return json.RawMessage(`"` + strings.Repeat("x", n-2) + `"`)
}

func withPayload(tasks []NewTask, i int, p string) []NewTask {
	tasks[i].Payload = json.RawMessage(p)
	return tasks
}

func TestValidateSubmission(t *testing.T) {
	big := stringPayload(maxPayloadBytes + 1)
	tests := []struct {
		name       string
		tasks      []NewTask
		wantKind   error // nil means accepted
		wantReason string
	}{
		{name: "empty", tasks: []NewTask{}, wantKind: ErrInvalidGraph, wantReason: "workflow has no tasks: invalid graph"},
		{name: "10,001 tasks", tasks: manyTasks(10_001), wantKind: ErrMaxNodeCountExceeded, wantReason: "workflow has 10001 tasks, exceeding the limit of 10000: maximum node count exceeded"},
		{name: "duplicate id", tasks: tasksOf("A", "A"), wantKind: ErrInvalidGraph, wantReason: `task id "A" is declared more than once: invalid graph`},
		{
			name:       "unknown prerequisite",
			tasks:      []NewTask{{TaskDefinition: TaskDefinition{ID: "A", Prerequisites: []string{"C"}}}},
			wantKind:   ErrInvalidGraph,
			wantReason: `task "A" depends on unknown task "C": invalid graph`,
		},
		{
			name:       "repeated prerequisite",
			tasks:      []NewTask{{TaskDefinition: TaskDefinition{ID: "A"}}, {TaskDefinition: TaskDefinition{ID: "B", Prerequisites: []string{"A", "A"}}}},
			wantKind:   ErrInvalidGraph,
			wantReason: `task "B" lists prerequisite "A" more than once: invalid graph`,
		},
		{
			name:     "two-task cycle",
			tasks:    []NewTask{{TaskDefinition: TaskDefinition{ID: "A", Prerequisites: []string{"B"}}}, {TaskDefinition: TaskDefinition{ID: "B", Prerequisites: []string{"A"}}}},
			wantKind: ErrCycleDetected,
		},
		{name: "self prerequisite", tasks: []NewTask{{TaskDefinition: TaskDefinition{ID: "A", Prerequisites: []string{"A"}}}}, wantKind: ErrCycleDetected, wantReason: `task "A" is on a dependency cycle: cycle detected`},
		{name: "51-task chain", tasks: chain(51), wantKind: ErrMaxDepthExceeded, wantReason: `task "c50" is more than 50 tasks deep: maximum DAG depth exceeded`},
		{name: "50-task chain", tasks: chain(50)},
		{name: "payload at the limit", tasks: withPayload(tasksOf("t1"), 0, string(stringPayload(maxPayloadBytes)))},
		{name: "payload over the limit", tasks: withPayload(tasksOf("t1"), 0, string(big)), wantKind: ErrPayloadTooLarge, wantReason: `task "t1": payload is 262145 bytes, exceeding the limit of 262144`},
		{name: "absent payload", tasks: tasksOf("t1")},
		{name: "255-code-point identifier", tasks: tasksOf(strings.Repeat("語", 255))},
		{name: "256-code-point identifier", tasks: tasksOf(strings.Repeat("語", 256)), wantKind: ErrInvalidInput},
		{name: "identifier with NUL", tasks: tasksOf("a\x00b"), wantKind: ErrInvalidInput, wantReason: `task "a\x00b": identifier contains a NUL character`},
		{name: "payload with NUL escape", tasks: withPayload(tasksOf("t1"), 0, `{"secret":"\u0000"}`), wantKind: ErrInvalidInput, wantReason: `task "t1": payload contains a \u0000 escape`},
		{name: "payload with unpaired surrogate", tasks: withPayload(tasksOf("t1"), 0, `{"secret":"\ud800"}`), wantKind: ErrInvalidInput, wantReason: `task "t1": payload contains an unpaired UTF-16 surrogate escape`},
		{name: "payload with out-of-range number", tasks: withPayload(tasksOf("t1"), 0, `{"secret":1e1073741824}`), wantKind: ErrInvalidInput, wantReason: `task "t1": payload contains a number outside the Datastore's numeric range`},
		{
			name:     "cycle wins over an oversized payload",
			tasks:    withPayload([]NewTask{{TaskDefinition: TaskDefinition{ID: "A", Prerequisites: []string{"A"}}}}, 0, string(big)),
			wantKind: ErrCycleDetected,
		},
		{
			name:       "oversized payload on task 5 wins over an unstorable identifier on task 1",
			tasks:      withPayload(tasksOf("a\x00", "t2", "t3", "t4", "t5"), 4, string(big)),
			wantKind:   ErrPayloadTooLarge,
			wantReason: `task "t5": payload is 262145 bytes, exceeding the limit of 262144`,
		},
		{
			name:       "identifier checked before the same task's payload",
			tasks:      withPayload(tasksOf("a\x00"), 0, `"\u0000"`),
			wantKind:   ErrInvalidInput,
			wantReason: `task "a\x00": identifier contains a NUL character`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSubmission(NewWorkflow{IdempotencyKey: submitKey, Tasks: tt.tasks})
			if tt.wantKind == nil {
				if err != nil {
					t.Fatalf("validateSubmission() = %v, want nil", err)
				}
				return
			}
			var verr *ValidationError
			if !errors.As(err, &verr) {
				t.Fatalf("validateSubmission() = %v, want a *ValidationError", err)
			}
			if !errors.Is(err, tt.wantKind) {
				t.Errorf("errors.Is(err, %v) = false; err = %v", tt.wantKind, err)
			}
			if tt.wantReason != "" && verr.Reason != tt.wantReason {
				t.Errorf("Reason = %q, want %q", verr.Reason, tt.wantReason)
			}
			if strings.Contains(verr.Reason, "secret") {
				t.Errorf("Reason %q contains payload content", verr.Reason)
			}
			if verr.Error() != "workflow service: submission rejected: "+verr.Reason {
				t.Errorf("Error() = %q", verr.Error())
			}
		})
	}
}

func TestSubmit_ValidationFailureWritesNothing(t *testing.T) {
	svc, f, store, promoter := newTestService(t)
	in := NewWorkflow{IdempotencyKey: submitKey, Tasks: []NewTask{
		{TaskDefinition: TaskDefinition{ID: "A", Prerequisites: []string{"B"}}},
		{TaskDefinition: TaskDefinition{ID: "B", Prerequisites: []string{"A"}}},
	}}

	_, created, err := svc.Submit(context.Background(), in)

	var verr *ValidationError
	if created || !errors.As(err, &verr) || !errors.Is(err, ErrCycleDetected) {
		t.Fatalf("Submit() = created %v, err %v; want a cycle *ValidationError", created, err)
	}
	if begins, _, _ := f.counts(); begins != 0 {
		t.Errorf("begins = %d, want 0", begins)
	}
	if store.inserts != 0 || promoter.called {
		t.Errorf("Insert calls = %d, promoter called = %v; want neither", store.inserts, promoter.called)
	}
}

func TestMarkEligible(t *testing.T) {
	wf := storedWorkflow()
	want := storedWorkflow()
	want.Tasks[1].State = task.StateEligible

	markEligible(&wf, []string{"id-b", "id-unknown"})

	if !reflect.DeepEqual(wf, want) {
		t.Errorf("Workflow = %+v,\nwant %+v", wf, want)
	}

	none := storedWorkflow()
	markEligible(&none, nil)
	if !reflect.DeepEqual(none, storedWorkflow()) {
		t.Errorf("no ids changed the Workflow: %+v", none)
	}
}
