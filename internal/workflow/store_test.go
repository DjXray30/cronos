package workflow

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"cronos/internal/task"
)

const (
	testWorkflowID = "0b8d2c4e-1f3a-4e5b-9c6d-7e8f9a0b1c2d"
	testKey        = "5a1f0c2e-3b4d-4c6e-8f9a-0b1c2d3e4f50"
	testTaskAID    = "a1a1a1a1-0000-4000-8000-000000000001"
	testTaskBID    = "b2b2b2b2-0000-4000-8000-000000000002"
)

var (
	testCreated = time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)
	testUpdated = time.Date(2026, 11, 3, 10, 0, 1, 0, time.UTC)
)

var workflowColumnNames = []string{
	"w.id", "w.idempotency_key", "w.status", "w.created_at", "w.updated_at",
	"t.id", "t.workflow_id", "t.name", "t.payload", "t.result_payload", "t.state", "t.worker_id",
	"t.lease_token", "t.expires_at", "t.next_eligible_at", "t.attempt_count", "t.created_at", "t.updated_at",
}

// workflowRow builds one scripted row: the Workflow columns followed by task columns.
// A nil task slice yields all-NULL task columns, as from a LEFT JOIN with no Task.
func workflowRow(status string, taskCols []driver.Value) []driver.Value {
	if taskCols == nil {
		taskCols = make([]driver.Value, 13)
	}
	row := make([]driver.Value, 0, 5+len(taskCols))
	row = append(row, testWorkflowID, testKey, status, testCreated, testUpdated)
	return append(row, taskCols...)
}

// pendingTaskCols builds the task columns of a freshly inserted Task.
func pendingTaskCols(id, name, payload string) []driver.Value {
	return []driver.Value{
		id, testWorkflowID, name, []byte(payload), nil, "Pending", nil,
		nil, nil, nil, int64(0), testCreated, testCreated,
	}
}

// pendingTask is the task.Task that pendingTaskCols scans into.
func pendingTask(id, name, payload string) task.Task {
	return task.Task{
		ID: id, WorkflowID: testWorkflowID, Name: name, Payload: json.RawMessage(payload),
		State: task.StatePending, CreatedAt: testCreated, UpdatedAt: testCreated,
	}
}

// twoTaskInput is A (absent payload) and B (depends on A).
func twoTaskInput() NewWorkflow {
	return NewWorkflow{
		IdempotencyKey: testKey,
		Tasks: []NewTask{
			{TaskDefinition: TaskDefinition{ID: "A"}},
			{TaskDefinition: TaskDefinition{ID: "B", Prerequisites: []string{"A"}}, Payload: json.RawMessage(`{"x":1}`)},
		},
	}
}

// twoTaskResult is what the insert statement returns for twoTaskInput.
func twoTaskResult() scriptedResult {
	return scriptedResult{
		columns: workflowColumnNames,
		rows: [][]driver.Value{
			workflowRow("Pending", pendingTaskCols(testTaskAID, "A", `{}`)),
			workflowRow("Pending", pendingTaskCols(testTaskBID, "B", `{"x": 1}`)),
		},
	}
}

func twoTaskWorkflow() Workflow {
	return Workflow{
		ID: testWorkflowID, IdempotencyKey: testKey, Status: StatusPending,
		CreatedAt: testCreated, UpdatedAt: testUpdated,
		Tasks: []task.Task{
			pendingTask(testTaskAID, "A", `{}`),
			pendingTask(testTaskBID, "B", `{"x": 1}`),
		},
	}
}

// queryOnlyHandle exposes only QueryContext, hiding any BeginTx of the wrapped handle.
type queryOnlyHandle struct {
	h DatastoreHandle
}

func (q queryOnlyHandle) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	rows, err := q.h.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query-only handle: %w", err)
	}
	return rows, nil
}

// beginCallerTx opens a caller transaction on db and rolls it back at cleanup.
func beginCallerTx(t *testing.T, db *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

func assertCounts(t *testing.T, f *fakeDB, begins, commits, rollbacks int) {
	t.Helper()
	if b, c, r := f.counts(); b != begins || c != commits || r != rollbacks {
		t.Errorf("begin/commit/rollback = %d/%d/%d, want %d/%d/%d", b, c, r, begins, commits, rollbacks)
	}
}

func assertNoSentinel(t *testing.T, err error) {
	t.Helper()
	for _, sentinel := range []error{ErrNotFound, ErrDuplicateIdempotencyKey, ErrInvalidInput, ErrInvalidGraph} {
		if errors.Is(err, sentinel) {
			t.Errorf("errors.Is(err, %v) = true, want false; err = %v", sentinel, err)
		}
	}
}

func TestStatusValues(t *testing.T) {
	tests := []struct {
		got  Status
		want string
	}{
		{StatusPending, "Pending"},
		{StatusSucceeded, "Succeeded"},
		{StatusFailed, "Failed"},
	}
	for _, tt := range tests {
		if string(tt.got) != tt.want {
			t.Errorf("Status = %q, want %q", tt.got, tt.want)
		}
	}
}

func TestWrapDatastoreError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cause := &fakeDatastoreError{msg: "connection reset"}

	err := wrapDatastoreError(ctx, "insert", cause)

	if !errors.Is(err, context.Canceled) {
		t.Errorf("errors.Is(err, context.Canceled) = false; err = %v", err)
	}
	var fake *fakeDatastoreError
	if !errors.As(err, &fake) {
		t.Errorf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
	}
	if !strings.HasPrefix(err.Error(), "workflow store: insert: ") {
		t.Errorf("err = %q, want prefix %q", err, "workflow store: insert: ")
	}
	if live := wrapDatastoreError(context.Background(), "insert", cause); errors.Is(live, context.Canceled) {
		t.Errorf("live context: errors.Is(err, context.Canceled) = true, want false")
	}
}

// scanScripted runs scanWorkflow over one scripted result.
func scanScripted(t *testing.T, r scriptedResult) (Workflow, bool) {
	t.Helper()
	db, _ := newFakeDB(t, r)
	rows, err := db.QueryContext(context.Background(), "scripted")
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	defer rows.Close()
	wf, found, err := scanWorkflow(rows)
	if err != nil {
		t.Fatalf("scanWorkflow: %v", err)
	}
	return wf, found
}

func TestScanWorkflow(t *testing.T) {
	t.Run("NULL columns give nil pointers and nil result payload", func(t *testing.T) {
		wf, found := scanScripted(t, scriptedResult{
			columns: workflowColumnNames,
			rows:    [][]driver.Value{workflowRow("Pending", pendingTaskCols(testTaskAID, "A", `{}`))},
		})
		if !found || len(wf.Tasks) != 1 {
			t.Fatalf("found = %v, tasks = %d, want true, 1", found, len(wf.Tasks))
		}
		tk := wf.Tasks[0]
		if tk.WorkerID != nil || tk.LeaseToken != nil || tk.ExpiresAt != nil || tk.NextEligibleAt != nil {
			t.Errorf("nullable pointers = %v %v %v %v, want all nil", tk.WorkerID, tk.LeaseToken, tk.ExpiresAt, tk.NextEligibleAt)
		}
		if tk.ResultPayload != nil {
			t.Errorf("ResultPayload = %q, want nil", tk.ResultPayload)
		}
	})

	t.Run("stored JSON null stays non-nil", func(t *testing.T) {
		cols := pendingTaskCols(testTaskAID, "A", `{}`)
		cols[4] = []byte("null")
		wf, _ := scanScripted(t, scriptedResult{columns: workflowColumnNames, rows: [][]driver.Value{workflowRow("Pending", cols)}})
		if got := wf.Tasks[0].ResultPayload; got == nil || string(got) != "null" {
			t.Errorf("ResultPayload = %#v, want non-nil \"null\"", got)
		}
	})

	t.Run("NULL task id gives no Tasks", func(t *testing.T) {
		wf, found := scanScripted(t, scriptedResult{columns: workflowColumnNames, rows: [][]driver.Value{workflowRow("Pending", nil)}})
		if !found || len(wf.Tasks) != 0 || wf.ID != testWorkflowID {
			t.Errorf("found = %v, id = %q, tasks = %d, want true, %q, 0", found, wf.ID, len(wf.Tasks), testWorkflowID)
		}
	})

	t.Run("zero rows is not found", func(t *testing.T) {
		if _, found := scanScripted(t, scriptedResult{columns: workflowColumnNames}); found {
			t.Error("found = true, want false")
		}
	})
}

func TestScanWorkflow_PopulatedNullableColumns(t *testing.T) {
	expires := testCreated.Add(time.Minute)
	cols := []driver.Value{
		testTaskAID, testWorkflowID, "A", []byte(`{}`), []byte(`{"ok":true}`), "Claimed", "worker-1",
		"c0ffee00-0000-4000-8000-000000000000", expires, expires, int64(3), testCreated, testUpdated,
	}
	wf, _ := scanScripted(t, scriptedResult{columns: workflowColumnNames, rows: [][]driver.Value{workflowRow("Pending", cols)}})
	tk := wf.Tasks[0]
	if tk.WorkerID == nil || *tk.WorkerID != "worker-1" || tk.LeaseToken == nil || tk.ExpiresAt == nil ||
		!tk.ExpiresAt.Equal(expires) || tk.NextEligibleAt == nil || tk.AttemptCount != 3 || tk.State != task.StateClaimed {
		t.Errorf("task = %+v, want populated lease fields", tk)
	}
}

func TestInsert_InvalidInputWithoutDatastoreAccess(t *testing.T) {
	def := func(id string, prereqs ...string) NewTask {
		return NewTask{TaskDefinition: TaskDefinition{ID: id, Prerequisites: prereqs}}
	}
	withPayload := func(id, payload string) NewTask {
		return NewTask{TaskDefinition: TaskDefinition{ID: id}, Payload: json.RawMessage(payload)}
	}
	long := strings.Repeat("é", 256)

	tests := []struct {
		name       string
		tasks      []NewTask
		wantGraph  bool
		wantQuoted []string
	}{
		{name: "no tasks", tasks: nil, wantGraph: true},
		{name: "duplicate identifier", tasks: []NewTask{def("A"), def("A")}, wantGraph: true, wantQuoted: []string{"A"}},
		{name: "unknown prerequisite", tasks: []NewTask{def("A"), def("B", "Z")}, wantGraph: true, wantQuoted: []string{"B", "Z"}},
		{name: "repeated prerequisite", tasks: []NewTask{def("A"), def("B", "A", "A")}, wantGraph: true, wantQuoted: []string{"B", "A"}},
		{name: "identifier too long", tasks: []NewTask{def("A"), def(long)}, wantQuoted: []string{long}},
		{name: "identifier with NUL", tasks: []NewTask{def("a\x00b")}, wantQuoted: []string{"a\x00b"}},
		{name: "identifier invalid UTF-8", tasks: []NewTask{def("a\xffb")}, wantQuoted: []string{"a\xffb"}},
		{name: "payload invalid JSON", tasks: []NewTask{def("A"), withPayload("P", `{`)}, wantQuoted: []string{"P"}},
		{name: "payload invalid UTF-8", tasks: []NewTask{withPayload("P", "\"\xff\"")}, wantQuoted: []string{"P"}},
		{name: "payload NUL escape", tasks: []NewTask{withPayload("P", `"\u0000"`)}, wantQuoted: []string{"P"}},
		{name: "payload unpaired surrogate", tasks: []NewTask{withPayload("P", `"\ud800"`)}, wantQuoted: []string{"P"}},
		{name: "payload number out of range", tasks: []NewTask{withPayload("P", `1e131072`)}, wantQuoted: []string{"P"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// recordingHandle has no BeginTx, so it also stands in for a caller transaction:
			// invalid input wins over everything and the handle is never called.
			h := &recordingHandle{}
			_, err := Store{}.Insert(context.Background(), h, NewWorkflow{IdempotencyKey: testKey, Tasks: tt.tasks})

			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("Insert() = %v, want ErrInvalidInput", err)
			}
			if errors.Is(err, ErrInvalidGraph) != tt.wantGraph {
				t.Errorf("errors.Is(err, ErrInvalidGraph) = %v, want %v", !tt.wantGraph, tt.wantGraph)
			}
			if h.calls != 0 {
				t.Errorf("handle calls = %d, want 0", h.calls)
			}
			if !strings.HasPrefix(err.Error(), "workflow store: insert: ") {
				t.Errorf("err = %q, want prefix %q", err, "workflow store: insert: ")
			}
			for _, id := range tt.wantQuoted {
				if !strings.Contains(err.Error(), fmt.Sprintf("%q", id)) {
					t.Errorf("err = %q, want it to quote %q", err, id)
				}
			}
		})
	}
}

func TestInsert_Scripted(t *testing.T) {
	t.Run("success on pool", func(t *testing.T) {
		db, f := newFakeDB(t, twoTaskResult())

		wf, err := Store{}.Insert(context.Background(), db, twoTaskInput())
		if err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		assertCounts(t, f, 1, 1, 0)
		if !reflect.DeepEqual(wf, twoTaskWorkflow()) {
			t.Errorf("Insert() = %+v, want %+v", wf, twoTaskWorkflow())
		}
		q := f.recorded()
		if len(q) != 1 || q[0].sql != insertWorkflowSQL {
			t.Fatalf("queries = %d, want 1 insert statement", len(q))
		}
		wantArgs := []any{testKey, []string{"A", "B"}, []string{"{}", `{"x":1}`}, []string{"A"}, []string{"B"}}
		if !reflect.DeepEqual(q[0].args, wantArgs) {
			t.Errorf("args = %#v, want %#v", q[0].args, wantArgs)
		}
	})

	t.Run("success on caller transaction", func(t *testing.T) {
		db, f := newFakeDB(t, twoTaskResult())
		tx := beginCallerTx(t, db)

		wf, err := Store{}.Insert(context.Background(), tx, twoTaskInput())
		if err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		assertCounts(t, f, 1, 0, 0) // the one Begin is the test's own
		if !reflect.DeepEqual(wf, twoTaskWorkflow()) {
			t.Errorf("Insert() = %+v, want %+v", wf, twoTaskWorkflow())
		}
	})

	t.Run("query-only handle is treated as a caller transaction", func(t *testing.T) {
		db, f := newFakeDB(t, twoTaskResult())
		tx := beginCallerTx(t, db)

		if _, err := (Store{}).Insert(context.Background(), queryOnlyHandle{h: tx}, twoTaskInput()); err != nil {
			t.Fatalf("Insert() = %v", err)
		}
		assertCounts(t, f, 1, 0, 0)
	})

	t.Run("duplicate key on pool", func(t *testing.T) {
		db, f := newFakeDB(t, scriptedResult{columns: workflowColumnNames})

		_, err := Store{}.Insert(context.Background(), db, twoTaskInput())
		if !errors.Is(err, ErrDuplicateIdempotencyKey) {
			t.Fatalf("Insert() = %v, want ErrDuplicateIdempotencyKey", err)
		}
		assertCounts(t, f, 1, 0, 1)
	})

	t.Run("duplicate key on caller transaction", func(t *testing.T) {
		db, f := newFakeDB(t, scriptedResult{columns: workflowColumnNames})
		tx := beginCallerTx(t, db)

		_, err := Store{}.Insert(context.Background(), tx, twoTaskInput())
		if !errors.Is(err, ErrDuplicateIdempotencyKey) {
			t.Fatalf("Insert() = %v, want ErrDuplicateIdempotencyKey", err)
		}
		assertCounts(t, f, 1, 0, 0)
	})

	t.Run("datastore failure on query, pool", func(t *testing.T) {
		db, f := newFakeDB(t, scriptedResult{err: &fakeDatastoreError{msg: "insert failed"}})

		_, err := Store{}.Insert(context.Background(), db, twoTaskInput())
		var fake *fakeDatastoreError
		if !errors.As(err, &fake) {
			t.Fatalf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
		}
		assertNoSentinel(t, err)
		assertCounts(t, f, 1, 0, 1)
	})

	t.Run("datastore failure on commit, pool", func(t *testing.T) {
		db, f := newFakeDB(t, twoTaskResult())
		f.commitErr = &fakeDatastoreError{msg: "connection lost during commit"}

		_, err := Store{}.Insert(context.Background(), db, twoTaskInput())
		// The outcome of a failed COMMIT round trip may be indeterminate (D-4): the server may
		// have committed. Callers resolve it with a same-key retry. Only the error shape is asserted.
		var fake *fakeDatastoreError
		if !errors.As(err, &fake) {
			t.Fatalf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
		}
		assertNoSentinel(t, err)
		if !strings.Contains(err.Error(), "insert: commit:") {
			t.Errorf("err = %q, want diagnostic %q", err, "insert: commit:")
		}
	})

	t.Run("cancellation during query", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		db, _ := newFakeDB(t, scriptedResult{err: &fakeDatastoreError{msg: "canceling statement"}, hook: cancel})

		_, err := Store{}.Insert(ctx, db, twoTaskInput())
		if !errors.Is(err, context.Canceled) {
			t.Errorf("errors.Is(err, context.Canceled) = false; err = %v", err)
		}
		var fake *fakeDatastoreError
		if !errors.As(err, &fake) {
			t.Errorf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
		}
	})
}

func TestGet_Scripted(t *testing.T) {
	reads := []struct {
		name  string
		query string
		read  func(ctx context.Context, h DatastoreHandle, arg string) (Workflow, error)
		arg   string
	}{
		{name: "GetByID", query: selectWorkflowByIDSQL, read: Store{}.GetByID, arg: testWorkflowID},
		{name: "GetByIdempotencyKey", query: selectWorkflowByKeySQL, read: Store{}.GetByIdempotencyKey, arg: testKey},
	}
	for _, rd := range reads {
		for _, inTx := range []bool{false, true} {
			handleName := map[bool]string{false: "pool", true: "caller transaction"}[inTx]
			t.Run(rd.name+"/not found/"+handleName, func(t *testing.T) {
				db, f := newFakeDB(t, scriptedResult{columns: workflowColumnNames})
				var h DatastoreHandle = db
				wantBegins := 0
				if inTx {
					h = beginCallerTx(t, db)
					wantBegins = 1 // the test's own
				}

				_, err := rd.read(context.Background(), h, rd.arg)
				if !errors.Is(err, ErrNotFound) {
					t.Fatalf("%s() = %v, want ErrNotFound", rd.name, err)
				}
				q := f.recorded()
				if len(q) != 1 || q[0].sql != rd.query || len(q[0].args) != 1 || q[0].args[0] != rd.arg {
					t.Errorf("queries = %+v, want exactly one %s query with $1 = %q", q, rd.name, rd.arg)
				}
				assertCounts(t, f, wantBegins, 0, 0)
			})
		}

		t.Run(rd.name+"/maps rows like scanWorkflow", func(t *testing.T) {
			db, f := newFakeDB(t, twoTaskResult())
			wf, err := rd.read(context.Background(), db, rd.arg)
			if err != nil {
				t.Fatalf("%s() = %v", rd.name, err)
			}
			if !reflect.DeepEqual(wf, twoTaskWorkflow()) {
				t.Errorf("%s() = %+v, want %+v", rd.name, wf, twoTaskWorkflow())
			}
			if len(f.recorded()) != 1 {
				t.Errorf("queries = %d, want 1", len(f.recorded()))
			}
			assertCounts(t, f, 0, 0, 0)
		})

		t.Run(rd.name+"/status returned verbatim", func(t *testing.T) {
			db, _ := newFakeDB(t, scriptedResult{columns: workflowColumnNames, rows: [][]driver.Value{workflowRow("SomethingElse", nil)}})
			wf, err := rd.read(context.Background(), db, rd.arg)
			if err != nil {
				t.Fatalf("%s() = %v", rd.name, err)
			}
			if wf.Status != "SomethingElse" {
				t.Errorf("Status = %q, want %q", wf.Status, "SomethingElse")
			}
		})

		t.Run(rd.name+"/datastore failure", func(t *testing.T) {
			db, _ := newFakeDB(t, scriptedResult{err: &fakeDatastoreError{msg: "boom"}})
			_, err := rd.read(context.Background(), db, rd.arg)
			var fake *fakeDatastoreError
			if !errors.As(err, &fake) {
				t.Fatalf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
			}
			assertNoSentinel(t, err)
			if !strings.HasPrefix(err.Error(), "workflow store: get by ") {
				t.Errorf("err = %q, want prefix %q", err, "workflow store: get by ")
			}
		})
	}
}

func TestResultSetFailures(t *testing.T) {
	failures := []struct {
		name   string
		script func(r scriptedResult) scriptedResult
	}{
		{name: "error from Next after the last row", script: func(r scriptedResult) scriptedResult {
			r.nextErr = &fakeDatastoreError{msg: "connection reset after rows"}
			return r
		}},
		{name: "error from Close", script: func(r scriptedResult) scriptedResult {
			r.closeErr = &fakeDatastoreError{msg: "close failed"}
			return r
		}},
	}
	ops := []struct {
		name string
		call func(db *sql.DB) error
	}{
		{name: "Insert", call: func(db *sql.DB) error {
			_, err := Store{}.Insert(context.Background(), db, twoTaskInput())
			return err
		}},
		{name: "GetByID", call: func(db *sql.DB) error {
			_, err := Store{}.GetByID(context.Background(), db, testWorkflowID)
			return err
		}},
		{name: "GetByIdempotencyKey", call: func(db *sql.DB) error {
			_, err := Store{}.GetByIdempotencyKey(context.Background(), db, testKey)
			return err
		}},
	}
	for _, op := range ops {
		for _, f := range failures {
			t.Run(op.name+"/"+f.name, func(t *testing.T) {
				db, _ := newFakeDB(t, f.script(twoTaskResult()))
				err := op.call(db)
				var fake *fakeDatastoreError
				if !errors.As(err, &fake) {
					t.Fatalf("%s() = %v, want a Datastore failure wrapping the scripted error", op.name, err)
				}
				assertNoSentinel(t, err)
			})
		}
	}
}

// fakeRollbackError is a scripted Rollback failure, distinct from fakeDatastoreError so that
// errors.As can reach each one when both are joined into a single error.
type fakeRollbackError struct {
	msg string
}

func (e *fakeRollbackError) Error() string { return e.msg }

func TestInsert_PoolRollbackFailureIsJoined(t *testing.T) {
	queryErr := &fakeDatastoreError{msg: "insert failed"}
	tests := []struct {
		name       string
		result     scriptedResult
		assertKind func(t *testing.T, err error)
	}{
		{
			name:   "duplicate key",
			result: scriptedResult{columns: workflowColumnNames},
			assertKind: func(t *testing.T, err error) {
				t.Helper()
				if !errors.Is(err, ErrDuplicateIdempotencyKey) {
					t.Errorf("errors.Is(err, ErrDuplicateIdempotencyKey) = false; err = %v", err)
				}
			},
		},
		{
			name:   "query failure",
			result: scriptedResult{err: queryErr},
			assertKind: func(t *testing.T, err error) {
				t.Helper()
				if !errors.Is(err, queryErr) {
					t.Errorf("errors.Is(err, scripted query error) = false; err = %v", err)
				}
				assertNoSentinel(t, err)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, f := newFakeDB(t, tt.result)
			rollbackErr := &fakeRollbackError{msg: "rollback failed"}
			f.rollbackErr = rollbackErr

			_, err := Store{}.Insert(context.Background(), db, twoTaskInput())

			tt.assertKind(t, err)
			var rb *fakeRollbackError
			if !errors.As(err, &rb) || rb != rollbackErr {
				t.Errorf("errors.As(err, *fakeRollbackError) did not reach the scripted rollback error; err = %v", err)
			}
			if !strings.Contains(err.Error(), "workflow store: insert: rollback:") {
				t.Errorf("err = %q, want it to contain %q", err, "workflow store: insert: rollback:")
			}
			assertCounts(t, f, 1, 0, 1)
		})
	}

	t.Run("success is unaffected: Rollback after Commit never reaches the driver", func(t *testing.T) {
		db, f := newFakeDB(t, twoTaskResult())
		f.rollbackErr = &fakeRollbackError{msg: "rollback failed"}

		if _, err := (Store{}).Insert(context.Background(), db, twoTaskInput()); err != nil {
			t.Fatalf("Insert() = %v, want nil", err)
		}
		assertCounts(t, f, 1, 1, 0)
	})
}
