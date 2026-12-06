package task

import (
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"
	"testing"
)

const testWorkflowID = "0b8f8c4e-2c0a-4a5e-9f3e-7d1b2a3c4d5e"

var promoteColumns = []string{"id"}

func TestPromoteTasksWithoutPrerequisites_QueryAndArguments(t *testing.T) {
	db, f := newFakeDB(t, scriptedResult{columns: promoteColumns})

	if _, err := (Store{}).PromoteTasksWithoutPrerequisites(context.Background(), db, testWorkflowID); err != nil {
		t.Fatalf("PromoteTasksWithoutPrerequisites() = %v", err)
	}

	got := f.recorded()
	if len(got) != 1 {
		t.Fatalf("queries = %d, want 1", len(got))
	}
	if got[0].sql != promoteTasksWithoutPrerequisitesSQL {
		t.Errorf("query = %q, want promoteTasksWithoutPrerequisitesSQL", got[0].sql)
	}
	wantArgs := []any{testWorkflowID, string(StatePending), string(StateEligible)}
	if !reflect.DeepEqual(got[0].args, wantArgs) {
		t.Errorf("args = %v, want %v", got[0].args, wantArgs)
	}
}

func TestPromoteTasksWithoutPrerequisites_ReturnsIDs(t *testing.T) {
	tests := []struct {
		name string
		rows [][]driver.Value
		want []string
	}{
		{name: "several ids", rows: [][]driver.Value{{"a"}, {"b"}, {"c"}}, want: []string{"a", "b", "c"}},
		{name: "zero rows", rows: nil, want: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, _ := newFakeDB(t, scriptedResult{columns: promoteColumns, rows: tt.rows})

			got, err := (Store{}).PromoteTasksWithoutPrerequisites(context.Background(), db, testWorkflowID)
			if err != nil {
				t.Fatalf("PromoteTasksWithoutPrerequisites() = %v", err)
			}
			if got == nil {
				t.Fatalf("ids = nil, want a non-nil slice")
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ids = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPromoteTasksWithoutPrerequisites_Errors(t *testing.T) {
	tests := []struct {
		name       string
		result     scriptedResult
		wantPrefix string
	}{
		{
			name:       "query error",
			result:     scriptedResult{err: &fakeDatastoreError{msg: "query failed"}},
			wantPrefix: "task store: promote: ",
		},
		{
			name:       "rows.Err error",
			result:     scriptedResult{columns: promoteColumns, rows: [][]driver.Value{{"a"}}, nextErr: &fakeDatastoreError{msg: "next failed"}},
			wantPrefix: "task store: promote: rows: ",
		},
		{
			// database/sql closes the rows once Next is exhausted and reports the driver's
			// Close error through rows.Err, so it carries the "rows:" prefix.
			name:       "close error",
			result:     scriptedResult{columns: promoteColumns, rows: [][]driver.Value{{"a"}}, closeErr: &fakeDatastoreError{msg: "close failed"}},
			wantPrefix: "task store: promote: rows: ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, _ := newFakeDB(t, tt.result)

			ids, err := (Store{}).PromoteTasksWithoutPrerequisites(context.Background(), db, testWorkflowID)
			if err == nil {
				t.Fatalf("PromoteTasksWithoutPrerequisites() = %v, nil; want an error", ids)
			}
			if !strings.HasPrefix(err.Error(), tt.wantPrefix) {
				t.Errorf("err = %q, want prefix %q", err, tt.wantPrefix)
			}
			var fake *fakeDatastoreError
			if !errors.As(err, &fake) {
				t.Errorf("errors.As(err, *fakeDatastoreError) = false, want true; err = %v", err)
			}
			if errors.Is(err, context.Canceled) {
				t.Errorf("live context: errors.Is(err, context.Canceled) = true, want false")
			}
		})
	}
}

func TestPromoteTasksWithoutPrerequisites_Cancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, _ := newFakeDB(t, scriptedResult{hook: cancel, err: &fakeDatastoreError{msg: "connection reset"}})

	_, err := (Store{}).PromoteTasksWithoutPrerequisites(ctx, db, testWorkflowID)

	if !errors.Is(err, context.Canceled) {
		t.Errorf("errors.Is(err, context.Canceled) = false, want true; err = %v", err)
	}
	if !strings.HasPrefix(err.Error(), "task store: promote: ") {
		t.Errorf("err = %q, want prefix %q", err, "task store: promote: ")
	}
}
