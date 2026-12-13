package worker

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// TC-131: the evaluation statements match 021/FR-002 to FR-004 and TDD §2, and take only the Task
// id. TC-132: the evaluation's sequence, row counts, failures, input checks and context handling.
// ---------------------------------------------------------------------------

// evalFakeStep is the fake's scripted answer to one ExecContext call. hook runs first, outside the
// fake's mutex, so a test can cancel the context mid-call.
type evalFakeStep struct {
	rowsAffected    int64
	rowsAffectedErr error
	err             error
	hook            func()
}

type evalFakeCall struct {
	query string
	args  []any
}

// evalFake is a driverless evaluationDatastore (R-07). It records every call and answers call n
// (0-based) from script[n]; a call past the script answers 1 row.
type evalFake struct {
	mu     sync.Mutex
	script []evalFakeStep
	calls  []evalFakeCall
}

func (f *evalFake) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	f.mu.Lock()
	n := len(f.calls)
	f.calls = append(f.calls, evalFakeCall{query: query, args: append([]any(nil), args...)})
	step := evalFakeStep{rowsAffected: 1}
	if n < len(f.script) {
		step = f.script[n]
	}
	f.mu.Unlock()
	if step.hook != nil {
		step.hook()
	}
	if step.err != nil {
		return nil, step.err
	}
	return evalFakeResult{rowsAffected: step.rowsAffected, rowsAffectedErr: step.rowsAffectedErr}, nil
}

func (f *evalFake) recorded() []evalFakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]evalFakeCall(nil), f.calls...)
}

func (f *evalFake) queries() []string {
	calls := f.recorded()
	out := make([]string, len(calls))
	for i, c := range calls {
		out[i] = c.query
	}
	return out
}

var errEvalFakeMisuse = errors.New("eval fake: misuse")

type evalFakeResult struct {
	rowsAffected    int64
	rowsAffectedErr error
}

func (evalFakeResult) LastInsertId() (int64, error) { return 0, errEvalFakeMisuse }

func (r evalFakeResult) RowsAffected() (int64, error) { return r.rowsAffected, r.rowsAffectedErr }

const evalTestTaskID = "task-1"

// evaluationStatements is the FR-001 order.
var evaluationStatements = []string{workflowLockStatement, eligibilityStatement, workflowCompletionStatement}

// evaluationSteps names each statement's step in error text, in FR-001 order.
var evaluationSteps = []string{"workflow lock", "eligibility", "completion"}

// The 021 spec's FR-002, FR-003 and FR-004 blocks, copied from specs/021-dag-evaluator-success/spec.md.
const (
	specWorkflowLockStatement = `SELECT id FROM workflows
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)
FOR NO KEY UPDATE`

	specEligibilityStatement = `WITH newly_eligible AS (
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

	specWorkflowCompletionStatement = `UPDATE workflows
SET status = 'Succeeded', updated_at = NOW()
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)
  AND NOT EXISTS (
    SELECT 1 FROM tasks WHERE workflow_id = (SELECT workflow_id FROM tasks WHERE id = $1) AND state != 'Succeeded'
  )`
)

// tddSection2Step returns the lines of TDD §2's SQL block strictly between the line starting with
// from and the line starting with to.
func tddSection2Step(t *testing.T, from, to string) string {
	t.Helper()
	block := tddFencedBlock(t, tddSection(t, "## 2. Eligibility Computation"), "sql")
	var out []string
	inside, done := false, false
	for line := range strings.SplitSeq(block, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case !inside && strings.HasPrefix(trimmed, from):
			inside = true
		case inside && strings.HasPrefix(trimmed, to):
			inside, done = false, true
		case inside:
			out = append(out, line)
		}
		if done {
			break
		}
	}
	if !done || len(out) == 0 {
		t.Fatalf("TDD §2 step between %q and %q not found", from, to)
	}
	return strings.Join(out, "\n")
}

func TestEvaluateOnSuccess_StatementsMatchSpecAndTDD(t *testing.T) {
	spec := []struct {
		name, constant, spec string
	}{
		{"workflow lock (FR-002)", workflowLockStatement, specWorkflowLockStatement},
		{"eligibility (FR-003)", eligibilityStatement, specEligibilityStatement},
		{"completion (FR-004)", workflowCompletionStatement, specWorkflowCompletionStatement},
	}
	for _, tc := range spec {
		t.Run("spec/"+tc.name, func(t *testing.T) {
			if got, want := normalizeStatement(tc.constant), normalizeStatement(tc.spec); got != want {
				t.Fatalf("statement differs from spec (whitespace collapsed)\n got: %s\nwant: %s", got, want)
			}
		})
	}
	tdd := []struct {
		name, constant, from, to string
	}{
		{"eligibility (TDD §2 step 2)", eligibilityStatement, "-- 2.", "-- 3."},
		{"completion (TDD §2 step 3)", workflowCompletionStatement, "-- 3.", "COMMIT;"},
	}
	for _, tc := range tdd {
		t.Run("tdd/"+tc.name, func(t *testing.T) {
			want := strings.ReplaceAll(normalizeStatement(tddSection2Step(t, tc.from, tc.to)), "$2", "$1")
			if got := normalizeStatement(tc.constant); got != want {
				t.Fatalf("statement differs from TDD (whitespace collapsed, $2 → $1)\n got: %s\nwant: %s", got, want)
			}
		})
	}
}

func TestEvaluateOnSuccess_TaskIDOnlyArgument(t *testing.T) {
	fake := &evalFake{script: []evalFakeStep{{rowsAffected: 1}, {rowsAffected: 0}, {rowsAffected: 0}}}
	if _, err := evaluateOnSuccess(t.Context(), fake, evalTestTaskID); err != nil {
		t.Fatalf("evaluateOnSuccess() error = %v", err)
	}
	calls := fake.recorded()
	if len(calls) != len(evaluationStatements) {
		t.Fatalf("calls = %d, want %d", len(calls), len(evaluationStatements))
	}
	for i, c := range calls {
		if want := []any{evalTestTaskID}; !reflect.DeepEqual(c.args, want) {
			t.Fatalf("call %d (%s) args = %#v, want %#v", i, evaluationSteps[i], c.args, want)
		}
	}
}

func TestEvaluateOnSuccess_Sequence(t *testing.T) {
	fake := &evalFake{script: []evalFakeStep{{rowsAffected: 1}, {rowsAffected: 2}, {rowsAffected: 1}}}
	if _, err := evaluateOnSuccess(t.Context(), fake, evalTestTaskID); err != nil {
		t.Fatalf("evaluateOnSuccess() error = %v", err)
	}
	if got := fake.queries(); !reflect.DeepEqual(got, evaluationStatements) {
		t.Fatalf("queries:\n%q\nwant:\n%q", got, evaluationStatements)
	}
}

func TestEvaluateOnSuccess_RowCounts(t *testing.T) {
	for _, eligible := range []int64{0, 1, 5} {
		for _, completed := range []int64{0, 1} {
			t.Run("valid", func(t *testing.T) {
				fake := &evalFake{script: []evalFakeStep{{rowsAffected: 1}, {rowsAffected: eligible}, {rowsAffected: completed}}}
				got, err := evaluateOnSuccess(t.Context(), fake, evalTestTaskID)
				if err != nil {
					t.Fatalf("eligible %d completion %d: error = %v", eligible, completed, err)
				}
				if want := (dagEvaluation{newlyEligible: eligible, workflowSucceeded: completed == 1}); got != want {
					t.Fatalf("eligible %d completion %d: result = %+v, want %+v", eligible, completed, got, want)
				}
			})
		}
	}
	invalid := []struct {
		name      string
		script    []evalFakeStep
		wantCalls int
		wantText  string
	}{
		{"lock 0", []evalFakeStep{{rowsAffected: 0}}, 1, "workflow lock rows affected"},
		{"lock 2", []evalFakeStep{{rowsAffected: 2}}, 1, "workflow lock rows affected"},
		{"completion 2", []evalFakeStep{{rowsAffected: 1}, {rowsAffected: 1}, {rowsAffected: 2}}, 3, "completion rows affected"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			fake := &evalFake{script: tc.script}
			got, err := evaluateOnSuccess(t.Context(), fake, evalTestTaskID)
			if !errors.Is(err, errUnexpectedEvaluationRowCount) {
				t.Fatalf("error = %v, want errUnexpectedEvaluationRowCount", err)
			}
			if !strings.Contains(err.Error(), tc.wantText) {
				t.Fatalf("error %q does not contain %q", err, tc.wantText)
			}
			if got != (dagEvaluation{}) {
				t.Fatalf("result = %+v, want zero", got)
			}
			if calls := len(fake.recorded()); calls != tc.wantCalls {
				t.Fatalf("calls = %d, want %d", calls, tc.wantCalls)
			}
		})
	}
}

var (
	errEvalFakeStatement    = errors.New("eval fake: statement failed")
	errEvalFakeRowsAffected = errors.New("eval fake: rows affected failed")
)

func TestEvaluateOnSuccess_StatementFailures(t *testing.T) {
	for i, step := range evaluationSteps {
		for _, kind := range []struct {
			name     string
			answer   evalFakeStep
			injected error
			prefix   string
		}{
			{"statement error", evalFakeStep{err: errEvalFakeStatement}, errEvalFakeStatement, step + ": "},
			{
				"rows affected error",
				evalFakeStep{rowsAffected: 1, rowsAffectedErr: errEvalFakeRowsAffected},
				errEvalFakeRowsAffected,
				step + " rows affected: ",
			},
		} {
			t.Run(step+"/"+kind.name, func(t *testing.T) {
				script := make([]evalFakeStep, i+1)
				for j := range i {
					script[j] = evalFakeStep{rowsAffected: 1}
				}
				script[i] = kind.answer
				fake := &evalFake{script: script}
				got, err := evaluateOnSuccess(t.Context(), fake, evalTestTaskID)
				if !errors.Is(err, kind.injected) {
					t.Fatalf("error = %v, want match for %v", err, kind.injected)
				}
				if errors.Is(err, errUnexpectedEvaluationRowCount) {
					t.Fatalf("error %v matches errUnexpectedEvaluationRowCount", err)
				}
				if prefix := "worker: DAG evaluation: " + kind.prefix; !strings.HasPrefix(err.Error(), prefix) {
					t.Fatalf("error %q does not start with %q", err, prefix)
				}
				if got != (dagEvaluation{}) {
					t.Fatalf("result = %+v, want zero", got)
				}
				if queries := fake.queries(); !reflect.DeepEqual(queries, evaluationStatements[:i+1]) {
					t.Fatalf("queries:\n%q\nwant:\n%q", queries, evaluationStatements[:i+1])
				}
			})
		}
	}
}

func TestEvaluateOnSuccess_RejectsInvalidInput(t *testing.T) {
	cases := []struct {
		name    string
		nilDS   bool
		ctx     func(t *testing.T) context.Context
		wantMsg string
	}{
		{"nil Datastore and empty id", true, func(t *testing.T) context.Context { t.Helper(); return t.Context() }, "Datastore handle is nil"},
		{"empty id", false, func(t *testing.T) context.Context { t.Helper(); return t.Context() }, "Task id is empty"},
		{"empty id with ended context", false, func(*testing.T) context.Context { return cancelledContext() }, "Task id is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &evalFake{}
			var ds evaluationDatastore = fake
			if tc.nilDS {
				ds = nil
			}
			got, err := evaluateOnSuccess(tc.ctx(t), ds, "")
			if !errors.Is(err, errInvalidEvaluationInput) {
				t.Fatalf("error = %v, want errInvalidEvaluationInput", err)
			}
			if want := "worker: DAG evaluation: invalid input: " + tc.wantMsg; err.Error() != want {
				t.Fatalf("error = %q, want %q", err, want)
			}
			if errors.Is(err, context.Canceled) {
				t.Fatalf("error %v matches context.Canceled; the input check must run first", err)
			}
			if got != (dagEvaluation{}) {
				t.Fatalf("result = %+v, want zero", got)
			}
			if calls := len(fake.recorded()); calls != 0 {
				t.Fatalf("calls = %d, want 0", calls)
			}
		})
	}
}

func TestEvaluateOnSuccess_ContextAlreadyDone(t *testing.T) {
	expired := func(t *testing.T) context.Context {
		t.Helper()
		ctx, cancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
		t.Cleanup(cancel)
		return ctx
	}
	for _, tc := range []struct {
		name string
		ctx  func(t *testing.T) context.Context
		want error
	}{
		{"cancelled", func(*testing.T) context.Context { return cancelledContext() }, context.Canceled},
		{"deadline exceeded", expired, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &evalFake{}
			got, err := evaluateOnSuccess(tc.ctx(t), fake, evalTestTaskID)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want match for %v", err, tc.want)
			}
			if prefix := "worker: DAG evaluation: context: "; !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("error %q does not start with %q", err, prefix)
			}
			if got != (dagEvaluation{}) {
				t.Fatalf("result = %+v, want zero", got)
			}
			if calls := len(fake.recorded()); calls != 0 {
				t.Fatalf("calls = %d, want 0", calls)
			}
		})
	}
}

func TestEvaluateOnSuccess_DriverErrorAfterContextEnds(t *testing.T) {
	for i, step := range evaluationSteps {
		t.Run(step, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			script := make([]evalFakeStep, i+1)
			for j := range i {
				script[j] = evalFakeStep{rowsAffected: 1}
			}
			script[i] = evalFakeStep{err: errEvalFakeStatement, hook: cancel}
			fake := &evalFake{script: script}
			_, err := evaluateOnSuccess(ctx, fake, evalTestTaskID)
			if !errors.Is(err, errEvalFakeStatement) || !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want match for both the driver error and context.Canceled", err)
			}
			if prefix := "worker: DAG evaluation: " + step + ": "; !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("error %q does not start with %q", err, prefix)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TC-140: the failure evaluation's statements match 022/FR-002 to FR-004, TDD §7 and TDD §6, and
// take only the Task id. TC-141: the failure evaluation's sequence, row counts, failures, input
// checks and context handling.
// ---------------------------------------------------------------------------

// failureEvaluationStatements is the 022/FR-001 order.
var failureEvaluationStatements = []string{workflowLockStatement, failureCascadeStatement, workflowFailureStatement}

// failureEvaluationSteps names each failure statement's step in error text, in 022/FR-001 order.
var failureEvaluationSteps = []string{"workflow lock", "cascade", "workflow failure"}

// The 022 spec's FR-003 and FR-004 blocks, copied from specs/022-dag-failure-cascade/spec.md.
const (
	specFailureCascadeStatement = `WITH RECURSIVE cascade_tasks AS (
    SELECT dependent_id AS id FROM task_edges WHERE prereq_id = $1
    UNION
    SELECT e.dependent_id FROM task_edges e
    INNER JOIN cascade_tasks ct ON e.prereq_id = ct.id
)
UPDATE tasks
SET state = 'Failed'
WHERE id IN (SELECT id FROM cascade_tasks) AND state IN ('Pending', 'Eligible')`

	specWorkflowFailureStatement = `UPDATE workflows SET status = 'Failed', updated_at = NOW()
WHERE id = (SELECT workflow_id FROM tasks WHERE id = $1)`
)

func TestEvaluateOnFailure_StatementsMatchSpecAndTDD(t *testing.T) {
	// Against the spec only whitespace may differ, so neither side goes through normalizeStatement,
	// which would also drop a trailing ';'.
	for _, tc := range []struct {
		name, constant, spec string
	}{
		{"cascade (FR-003)", failureCascadeStatement, specFailureCascadeStatement},
		{"workflow failure (FR-004)", workflowFailureStatement, specWorkflowFailureStatement},
	} {
		t.Run("spec/"+tc.name, func(t *testing.T) {
			if got, want := collapseWhitespace(tc.constant), collapseWhitespace(tc.spec); got != want {
				t.Fatalf("statement differs from spec (whitespace collapsed)\n got: %s\nwant: %s", got, want)
			}
		})
	}

	t.Run("tdd/cascade (TDD §7)", func(t *testing.T) {
		const tddPredicate, narrowed = "state != 'Failed'", "state IN ('Pending', 'Eligible')"
		tdd := normalizeStatement(tddFencedBlock(t, tddSection(t, "## 7. Strict Failure Cascading Rule"), "sql"))
		if n := strings.Count(tdd, tddPredicate); n != 1 {
			t.Fatalf("TDD §7 contains %q %d times, want 1", tddPredicate, n)
		}
		want := strings.Replace(tdd, tddPredicate, narrowed, 1)
		if got := collapseWhitespace(failureCascadeStatement); got != want {
			t.Fatalf("statement differs from TDD §7 (whitespace collapsed, predicate narrowed)\n got: %s\nwant: %s", got, want)
		}
	})

	t.Run("tdd/workflow failure (TDD §6)", func(t *testing.T) {
		goBlock := tddFencedBlock(t, tddSection(t, "## 6. Retry, Backoff Policy, and Poison-Task Handling"), "go")
		want := normalizeStatement(tddBacktickString(t, goBlock, "UPDATE workflows SET status = 'Failed'"))
		if got := collapseWhitespace(workflowFailureStatement); got != want {
			t.Fatalf("statement differs from TDD §6 (whitespace collapsed)\n got: %s\nwant: %s", got, want)
		}
	})
}

func TestEvaluateOnFailure_TaskIDOnlyArgument(t *testing.T) {
	fake := &evalFake{script: []evalFakeStep{{rowsAffected: 1}, {rowsAffected: 0}, {rowsAffected: 1}}}
	if _, err := evaluateOnFailure(t.Context(), fake, evalTestTaskID); err != nil {
		t.Fatalf("evaluateOnFailure() error = %v", err)
	}
	calls := fake.recorded()
	if len(calls) != len(failureEvaluationStatements) {
		t.Fatalf("calls = %d, want %d", len(calls), len(failureEvaluationStatements))
	}
	// 022/FR-002 is 021/FR-002's statement: the very constant TC-131 compares with the 021 spec.
	if calls[0].query != workflowLockStatement {
		t.Fatalf("first query = %q, want workflowLockStatement", calls[0].query)
	}
	for i, c := range calls {
		if want := []any{evalTestTaskID}; !reflect.DeepEqual(c.args, want) {
			t.Fatalf("call %d (%s) args = %#v, want %#v", i, failureEvaluationSteps[i], c.args, want)
		}
	}
}

func TestEvaluateOnFailure_Sequence(t *testing.T) {
	fake := &evalFake{script: []evalFakeStep{{rowsAffected: 1}, {rowsAffected: 4}, {rowsAffected: 1}}}
	got, err := evaluateOnFailure(t.Context(), fake, evalTestTaskID)
	if err != nil {
		t.Fatalf("evaluateOnFailure() error = %v", err)
	}
	if got != 4 {
		t.Fatalf("cascaded = %d, want 4", got)
	}
	if queries := fake.queries(); !reflect.DeepEqual(queries, failureEvaluationStatements) {
		t.Fatalf("queries:\n%q\nwant:\n%q", queries, failureEvaluationStatements)
	}
}

func TestEvaluateOnFailure_RowCounts(t *testing.T) {
	for _, cascaded := range []int64{0, 1, 5} {
		t.Run("valid cascade "+strconv.FormatInt(cascaded, 10), func(t *testing.T) {
			fake := &evalFake{script: []evalFakeStep{{rowsAffected: 1}, {rowsAffected: cascaded}, {rowsAffected: 1}}}
			got, err := evaluateOnFailure(t.Context(), fake, evalTestTaskID)
			if err != nil {
				t.Fatalf("error = %v", err)
			}
			if got != cascaded {
				t.Fatalf("cascaded = %d, want %d", got, cascaded)
			}
		})
	}
	invalid := []struct {
		name   string
		script []evalFakeStep
		step   string
	}{
		{"lock 0", []evalFakeStep{{rowsAffected: 0}}, "workflow lock"},
		{"lock 2", []evalFakeStep{{rowsAffected: 2}}, "workflow lock"},
		{"cascade -1", []evalFakeStep{{rowsAffected: 1}, {rowsAffected: -1}}, "cascade"},
		{"workflow failure 0", []evalFakeStep{{rowsAffected: 1}, {rowsAffected: 1}, {rowsAffected: 0}}, "workflow failure"},
		{"workflow failure 2", []evalFakeStep{{rowsAffected: 1}, {rowsAffected: 1}, {rowsAffected: 2}}, "workflow failure"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			fake := &evalFake{script: tc.script}
			got, err := evaluateOnFailure(t.Context(), fake, evalTestTaskID)
			if !errors.Is(err, errUnexpectedEvaluationRowCount) {
				t.Fatalf("error = %v, want errUnexpectedEvaluationRowCount", err)
			}
			if prefix := "worker: DAG evaluation: " + tc.step + " rows affected: "; !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("error %q does not start with %q", err, prefix)
			}
			if got != 0 {
				t.Fatalf("cascaded = %d, want 0", got)
			}
			if calls := len(fake.recorded()); calls != len(tc.script) {
				t.Fatalf("calls = %d, want %d", calls, len(tc.script))
			}
		})
	}
}

func TestEvaluateOnFailure_StatementFailures(t *testing.T) {
	for i, step := range failureEvaluationSteps {
		for _, kind := range []struct {
			name     string
			answer   evalFakeStep
			injected error
			prefix   string
		}{
			{"statement error", evalFakeStep{err: errEvalFakeStatement}, errEvalFakeStatement, step + ": "},
			{
				"rows affected error",
				evalFakeStep{rowsAffected: 1, rowsAffectedErr: errEvalFakeRowsAffected},
				errEvalFakeRowsAffected,
				step + " rows affected: ",
			},
		} {
			t.Run(step+"/"+kind.name, func(t *testing.T) {
				script := make([]evalFakeStep, i+1)
				for j := range i {
					script[j] = evalFakeStep{rowsAffected: 1}
				}
				script[i] = kind.answer
				fake := &evalFake{script: script}
				got, err := evaluateOnFailure(t.Context(), fake, evalTestTaskID)
				if !errors.Is(err, kind.injected) {
					t.Fatalf("error = %v, want match for %v", err, kind.injected)
				}
				if errors.Is(err, errUnexpectedEvaluationRowCount) {
					t.Fatalf("error %v matches errUnexpectedEvaluationRowCount", err)
				}
				if prefix := "worker: DAG evaluation: " + kind.prefix; !strings.HasPrefix(err.Error(), prefix) {
					t.Fatalf("error %q does not start with %q", err, prefix)
				}
				if got != 0 {
					t.Fatalf("cascaded = %d, want 0", got)
				}
				if queries := fake.queries(); !reflect.DeepEqual(queries, failureEvaluationStatements[:i+1]) {
					t.Fatalf("queries:\n%q\nwant:\n%q", queries, failureEvaluationStatements[:i+1])
				}
			})
		}
	}
}

func TestEvaluateOnFailure_RejectsInvalidInput(t *testing.T) {
	cases := []struct {
		name    string
		nilDS   bool
		ctx     func(t *testing.T) context.Context
		wantMsg string
	}{
		{"nil Datastore and empty id", true, func(t *testing.T) context.Context { t.Helper(); return t.Context() }, "Datastore handle is nil"},
		{"empty id", false, func(t *testing.T) context.Context { t.Helper(); return t.Context() }, "Task id is empty"},
		{"empty id with ended context", false, func(*testing.T) context.Context { return cancelledContext() }, "Task id is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &evalFake{}
			var ds evaluationDatastore = fake
			if tc.nilDS {
				ds = nil
			}
			got, err := evaluateOnFailure(tc.ctx(t), ds, "")
			if !errors.Is(err, errInvalidEvaluationInput) {
				t.Fatalf("error = %v, want errInvalidEvaluationInput", err)
			}
			if want := "worker: DAG evaluation: invalid input: " + tc.wantMsg; err.Error() != want {
				t.Fatalf("error = %q, want %q", err, want)
			}
			if errors.Is(err, context.Canceled) {
				t.Fatalf("error %v matches context.Canceled; the input check must run first", err)
			}
			if got != 0 {
				t.Fatalf("cascaded = %d, want 0", got)
			}
			if calls := len(fake.recorded()); calls != 0 {
				t.Fatalf("calls = %d, want 0", calls)
			}
		})
	}
}

func TestEvaluateOnFailure_ContextAlreadyDone(t *testing.T) {
	expired := func(t *testing.T) context.Context {
		t.Helper()
		ctx, cancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
		t.Cleanup(cancel)
		return ctx
	}
	for _, tc := range []struct {
		name string
		ctx  func(t *testing.T) context.Context
		want error
	}{
		{"cancelled", func(*testing.T) context.Context { return cancelledContext() }, context.Canceled},
		{"deadline exceeded", expired, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &evalFake{}
			got, err := evaluateOnFailure(tc.ctx(t), fake, evalTestTaskID)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want match for %v", err, tc.want)
			}
			if prefix := "worker: DAG evaluation: context: "; !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("error %q does not start with %q", err, prefix)
			}
			if got != 0 {
				t.Fatalf("cascaded = %d, want 0", got)
			}
			if calls := len(fake.recorded()); calls != 0 {
				t.Fatalf("calls = %d, want 0", calls)
			}
		})
	}
}

func TestEvaluateOnFailure_DriverErrorAfterContextEnds(t *testing.T) {
	for i, step := range failureEvaluationSteps {
		t.Run(step, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			script := make([]evalFakeStep, i+1)
			for j := range i {
				script[j] = evalFakeStep{rowsAffected: 1}
			}
			script[i] = evalFakeStep{err: errEvalFakeStatement, hook: cancel}
			fake := &evalFake{script: script}
			_, err := evaluateOnFailure(ctx, fake, evalTestTaskID)
			if !errors.Is(err, errEvalFakeStatement) || !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want match for both the driver error and context.Canceled", err)
			}
			if prefix := "worker: DAG evaluation: " + step + ": "; !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("error %q does not start with %q", err, prefix)
			}
		})
	}
}
