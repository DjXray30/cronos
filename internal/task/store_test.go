package task

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

const testTaskID = "6f1c1f0e-8a43-4c11-9d1e-3b7c2a0f5e01"

var transitionColumns = []string{"applied", "exists", "notified"}

func TestWrapDatastoreError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cause := &fakeDatastoreError{msg: "connection reset"}

	err := wrapDatastoreError(ctx, cause)

	if !errors.Is(err, context.Canceled) {
		t.Errorf("errors.Is(err, context.Canceled) = false, want true; err = %v", err)
	}
	var fake *fakeDatastoreError
	if !errors.As(err, &fake) {
		t.Errorf("errors.As(err, *fakeDatastoreError) = false, want true; err = %v", err)
	}
	if !strings.HasPrefix(err.Error(), "task store: transition: ") {
		t.Errorf("err = %q, want prefix %q", err, "task store: transition: ")
	}

	live := wrapDatastoreError(context.Background(), cause)
	if errors.Is(live, context.Canceled) {
		t.Errorf("live context: errors.Is(err, context.Canceled) = true, want false")
	}
}

func TestTransitionOutcome(t *testing.T) {
	tests := []struct {
		name       string
		applied    bool
		taskExists bool
		want       error
	}{
		{name: "applied", applied: true, taskExists: true, want: nil},
		{name: "not found", applied: false, taskExists: false, want: ErrNotFound},
		{name: "conflict", applied: false, taskExists: true, want: ErrStateConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := transitionOutcome(tt.applied, tt.taskExists); !errors.Is(got, tt.want) || (tt.want == nil && got != nil) {
				t.Errorf("transitionOutcome(%v, %v) = %v, want %v", tt.applied, tt.taskExists, got, tt.want)
			}
		})
	}
}

// expectedRefusal is the FR-018 step 1 or 2 kind for a pair, derived independently of ValidateTransition.
func expectedRefusal(from, to State) error {
	known := map[State]bool{
		StatePending: true, StateEligible: true, StateClaimed: true, StateSucceeded: true, StateFailed: true,
	}
	switch {
	case !known[from] || !known[to]:
		return ErrUnknownState
	case from == StateSucceeded || from == StateFailed:
		return ErrTerminalState
	case from == StateEligible && to == StateClaimed,
		from == StateClaimed && (to == StateSucceeded || to == StateFailed || to == StateEligible):
		return ErrLeaseBoundTransition
	case from == StatePending && (to == StateEligible || to == StateFailed):
		return nil
	default:
		return ErrInvalidTransition
	}
}

func TestTransition_RefusedWithoutDatastoreAccess(t *testing.T) {
	states := []State{StatePending, StateEligible, StateClaimed, StateSucceeded, StateFailed, "Bogus", ""}
	refused := 0
	for _, from := range states {
		for _, to := range states {
			want := expectedRefusal(from, to)
			if want == nil {
				continue
			}
			refused++
			t.Run(string(from)+"->"+string(to), func(t *testing.T) {
				h := &recordingHandle{}
				err := Store{}.Transition(context.Background(), h, testTaskID, from, to)
				if !errors.Is(err, want) {
					t.Fatalf("Transition(%q, %q) = %v, want kind %v", from, to, err, want)
				}
				if h.calls != 0 {
					t.Errorf("handle calls = %d, want 0", h.calls)
				}
				if !strings.HasPrefix(err.Error(), "task store: transition: ") {
					t.Errorf("err = %q, want prefix %q", err, "task store: transition: ")
				}
			})
		}
	}
	if refused != len(states)*len(states)-2 {
		t.Fatalf("refused pairs = %d, want %d", refused, len(states)*len(states)-2)
	}
}

func TestTransition_ScriptedOutcomes(t *testing.T) {
	tests := []struct {
		name     string
		to       State
		row      []driver.Value
		want     error
		wantNote bool
	}{
		{name: "applied to Eligible", to: StateEligible, row: []driver.Value{true, true, int64(1)}, want: nil, wantNote: true},
		{name: "applied to Failed", to: StateFailed, row: []driver.Value{true, true, int64(0)}, want: nil, wantNote: false},
		{name: "not found", to: StateEligible, row: []driver.Value{false, false, int64(0)}, want: ErrNotFound, wantNote: true},
		{name: "conflict", to: StateEligible, row: []driver.Value{false, true, int64(0)}, want: ErrStateConflict, wantNote: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, f := newFakeDB(t, scriptedResult{columns: transitionColumns, rows: [][]driver.Value{tt.row}})

			err := Store{}.Transition(context.Background(), db, testTaskID, StatePending, tt.to)

			if tt.want == nil && err != nil {
				t.Fatalf("Transition() = %v, want nil", err)
			}
			if tt.want != nil {
				if !errors.Is(err, tt.want) {
					t.Fatalf("Transition() = %v, want kind %v", err, tt.want)
				}
				if !strings.HasPrefix(err.Error(), "task store: transition: ") {
					t.Errorf("err = %q, want prefix %q", err, "task store: transition: ")
				}
			}
			q := f.recorded()
			if len(q) != 1 {
				t.Fatalf("queries = %d, want 1", len(q))
			}
			wantArgs := []any{testTaskID, "Pending", string(tt.to), tt.wantNote}
			if len(q[0].args) != len(wantArgs) {
				t.Fatalf("args = %v, want %v", q[0].args, wantArgs)
			}
			for i := range wantArgs {
				if q[0].args[i] != wantArgs[i] {
					t.Errorf("arg $%d = %#v, want %#v", i+1, q[0].args[i], wantArgs[i])
				}
			}
			if b, c, r := f.counts(); b != 0 || c != 0 || r != 0 {
				t.Errorf("begin/commit/rollback = %d/%d/%d, want 0/0/0", b, c, r)
			}
		})
	}
}

func TestTransition_DatastoreFailure(t *testing.T) {
	cause := &fakeDatastoreError{msg: "server closed the connection"}
	db, _ := newFakeDB(t, scriptedResult{err: cause})

	err := Store{}.Transition(context.Background(), db, testTaskID, StatePending, StateEligible)

	var fake *fakeDatastoreError
	if !errors.As(err, &fake) {
		t.Fatalf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
	}
	for _, sentinel := range []error{
		ErrNotFound, ErrStateConflict, ErrLeaseBoundTransition,
		ErrInvalidTransition, ErrTerminalState, ErrUnknownState,
		context.Canceled, context.DeadlineExceeded,
	} {
		if errors.Is(err, sentinel) {
			t.Errorf("errors.Is(err, %v) = true, want false", sentinel)
		}
	}
	if !strings.HasPrefix(err.Error(), "task store: transition: ") {
		t.Errorf("err = %q, want prefix %q", err, "task store: transition: ")
	}
}

func TestTransition_Cancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, _ := newFakeDB(t, scriptedResult{err: &fakeDatastoreError{msg: "canceling statement"}, hook: cancel})

	err := Store{}.Transition(ctx, db, testTaskID, StatePending, StateEligible)

	if !errors.Is(err, context.Canceled) {
		t.Errorf("errors.Is(err, context.Canceled) = false; err = %v", err)
	}
	var fake *fakeDatastoreError
	if !errors.As(err, &fake) {
		t.Errorf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
	}
	if !strings.HasPrefix(err.Error(), "task store: transition: ") {
		t.Errorf("err = %q, want prefix %q", err, "task store: transition: ")
	}
}

// assertTransitionDatastoreFailure checks that err is a Datastore failure: non-nil, prefixed,
// and matching none of the store's or S-05's kinds.
func assertTransitionDatastoreFailure(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("Transition() = nil, want a Datastore failure")
	}
	for _, sentinel := range []error{
		ErrNotFound, ErrStateConflict, ErrLeaseBoundTransition,
		ErrInvalidTransition, ErrTerminalState, ErrUnknownState,
	} {
		if errors.Is(err, sentinel) {
			t.Errorf("errors.Is(err, %v) = true, want a Datastore failure; err = %v", sentinel, err)
		}
	}
	if !strings.HasPrefix(err.Error(), "task store: transition: ") {
		t.Errorf("err = %q, want prefix %q", err, "task store: transition: ")
	}
}

func TestTransition_ResultSetFailures(t *testing.T) {
	appliedRow := []driver.Value{true, true, int64(1)}
	tests := []struct {
		name     string
		result   scriptedResult
		wantFake bool
	}{
		{
			name:     "error from Next after the last row",
			result:   scriptedResult{columns: transitionColumns, rows: [][]driver.Value{appliedRow}, nextErr: &fakeDatastoreError{msg: "connection reset after row"}},
			wantFake: true,
		},
		{
			name:     "error from Close",
			result:   scriptedResult{columns: transitionColumns, rows: [][]driver.Value{appliedRow}, closeErr: &fakeDatastoreError{msg: "close failed"}},
			wantFake: true,
		},
		{
			name:   "second row",
			result: scriptedResult{columns: transitionColumns, rows: [][]driver.Value{appliedRow, appliedRow}},
		},
		{
			name:   "no row",
			result: scriptedResult{columns: transitionColumns},
		},
		{
			name:   "Scan error",
			result: scriptedResult{columns: transitionColumns[:2], rows: [][]driver.Value{{true, true}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, _ := newFakeDB(t, tt.result)

			err := Store{}.Transition(context.Background(), db, testTaskID, StatePending, StateEligible)

			assertTransitionDatastoreFailure(t, err)
			var fake *fakeDatastoreError
			if tt.wantFake && !errors.As(err, &fake) {
				t.Errorf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
			}
			if errors.Is(err, context.Canceled) {
				t.Errorf("live context: errors.Is(err, context.Canceled) = true; err = %v", err)
			}
		})
	}
}

func TestTransition_CancellationWhileReadingResult(t *testing.T) {
	appliedRow := []driver.Value{true, true, int64(1)}
	tests := []struct {
		name   string
		result func(cancel func()) scriptedResult
	}{
		{
			name: "cancelled, then Next fails after the last row",
			result: func(cancel func()) scriptedResult {
				return scriptedResult{
					columns: transitionColumns, rows: [][]driver.Value{appliedRow},
					nextErr: &fakeDatastoreError{msg: "canceling statement"}, nextHook: cancel,
				}
			},
		},
		{
			name: "cancelled, then Close fails",
			result: func(cancel func()) scriptedResult {
				return scriptedResult{
					columns: transitionColumns, rows: [][]driver.Value{appliedRow},
					closeErr: &fakeDatastoreError{msg: "conn closed"}, closeHook: cancel,
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			db, _ := newFakeDB(t, tt.result(cancel))

			err := Store{}.Transition(ctx, db, testTaskID, StatePending, StateEligible)

			assertTransitionDatastoreFailure(t, err)
			if !errors.Is(err, context.Canceled) {
				t.Errorf("errors.Is(err, context.Canceled) = false; err = %v", err)
			}
			var fake *fakeDatastoreError
			if !errors.As(err, &fake) {
				t.Errorf("errors.As(err, *fakeDatastoreError) = false; err = %v", err)
			}
		})
	}
}
