package worker

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"math"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"cronos/internal/task"
)

// ---------------------------------------------------------------------------
// TC-109: commit statements match the TDD and take parameters in its order.
// TC-110: commit outcomes, the retry sequence and input validation.
// TC-111: the commit decision, the backoff and the stored result encoding.
// ---------------------------------------------------------------------------

// testCommitLease is the Lease every unit commit test commits under.
var testCommitLease = lease{taskID: "task-1", token: "lease-token-1", workerIdentity: testWorkerIdentity}

// testResultJSON is the result the success path stores in unit tests.
const testResultJSON = `{"status_code":200,"body":"ok","body_truncated":false}`

// commitFunc is the shape shared by the three commit paths, the success path closing over
// testResultJSON.
type commitFunc struct {
	name  string
	state task.State
	fn    func(ctx context.Context, ds commitDatastore, l lease, attemptCount int) (commitOutcome, error)
}

func successCommitFunc() commitFunc {
	return commitFunc{
		name: "success", state: task.StateSucceeded,
		fn: func(ctx context.Context, ds commitDatastore, l lease, n int) (commitOutcome, error) {
			return commitSuccess(ctx, ds, l, n, testResultJSON)
		},
	}
}

func allCommitFuncs() []commitFunc {
	return []commitFunc{
		successCommitFunc(),
		{name: "retry", state: task.StateEligible, fn: commitRetry},
		{name: "terminal", state: task.StateFailed, fn: commitTerminal},
	}
}

// tddDocument returns docs/07's text.
func tddDocument(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../docs/07_technical_design_document.md")
	if err != nil {
		t.Fatalf("read TDD: %v", err)
	}
	return string(raw)
}

// tddSection returns docs/07's text from heading up to the next "## " heading.
func tddSection(t *testing.T, heading string) string {
	t.Helper()
	_, section, ok := strings.Cut(tddDocument(t), heading)
	if !ok {
		t.Fatalf("TDD heading %q not found", heading)
	}
	if i := strings.Index(section, "\n## "); i >= 0 {
		section = section[:i]
	}
	return section
}

// tddFencedBlock returns the body of the first ```lang block in section.
func tddFencedBlock(t *testing.T, section, lang string) string {
	t.Helper()
	_, block, ok := strings.Cut(section, "```"+lang)
	if !ok {
		t.Fatalf("TDD %s block not found", lang)
	}
	block, _, ok = strings.Cut(block, "```")
	if !ok {
		t.Fatalf("TDD %s block not terminated", lang)
	}
	return block
}

// tddBacktickString returns the backtick-quoted string in block that starts with prefix and
// contains every one of contains, failing unless exactly one does.
func tddBacktickString(t *testing.T, block, prefix string, contains ...string) string {
	t.Helper()
	parts := strings.Split(block, "`")
	var found []string
	for i := 1; i < len(parts); i += 2 {
		candidate := parts[i]
		if !strings.HasPrefix(candidate, prefix) {
			continue
		}
		ok := true
		for _, c := range contains {
			ok = ok && strings.Contains(candidate, c)
		}
		if ok {
			found = append(found, candidate)
		}
	}
	if len(found) != 1 {
		t.Fatalf("TDD backtick strings starting %q: found %d, want 1", prefix, len(found))
	}
	return found[0]
}

func normalizeStatement(s string) string {
	return strings.TrimSuffix(collapseWhitespace(s), ";")
}

func TestCommit_StatementsMatchTDD(t *testing.T) {
	section5 := tddSection(t, "## 5. Commit-Time Lease Revalidation")
	goBlock := tddFencedBlock(t, tddSection(t, "## 6. Retry, Backoff Policy"), "go")
	cases := []struct {
		name, constant, tdd string
	}{
		{"success (TDD §5)", successCommitStatement, tddFencedBlock(t, section5, "sql")},
		{"retry (TDD §6)", retryCommitStatement, tddBacktickString(t, goBlock, "UPDATE tasks", "SET state = 'Eligible'")},
		{"notify (TDD §6)", notifyEligibleStatement, tddBacktickString(t, goBlock, "SELECT pg_notify('task_eligible', $1)")},
		{"terminal (TDD §6)", terminalCommitStatement, tddBacktickString(t, goBlock, "UPDATE tasks SET state = 'Failed'")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, want := normalizeStatement(tc.constant), normalizeStatement(tc.tdd); got != want {
				t.Fatalf("statement differs from TDD (whitespace collapsed)\n got: %s\nwant: %s", got, want)
			}
		})
	}
}

func TestChooseCommit_Table(t *testing.T) {
	const maxAttempts = 3
	want := map[executionOutcome][]commitPath{
		executionSucceeded:        {commitPathSuccess, commitPathSuccess, commitPathSuccess, commitPathSuccess},
		executionPermanentFailure: {commitPathRetry, commitPathRetry, commitPathTerminal, commitPathTerminal},
		executionTransientFailure: {commitPathRetry, commitPathRetry, commitPathTerminal, commitPathTerminal},
		executionCancelled:        {commitPathNone, commitPathNone, commitPathNone, commitPathNone},
		executionOutcome("bogus"): {commitPathNone, commitPathNone, commitPathNone, commitPathNone},
	}
	for outcome, paths := range want {
		for i, wantPath := range paths {
			n := i + 1
			if got := chooseCommit(outcome, n, maxAttempts); got != wantPath {
				t.Errorf("chooseCommit(%q, %d, %d) = %d, want %d", outcome, n, maxAttempts, got, wantPath)
			}
		}
	}
	states := map[commitPath]task.State{
		commitPathNone:     "",
		commitPathSuccess:  task.StateSucceeded,
		commitPathRetry:    task.StateEligible,
		commitPathTerminal: task.StateFailed,
	}
	for path, wantState := range states {
		if got := path.targetState(); got != wantState {
			t.Errorf("commitPath(%d).targetState() = %q, want %q", path, got, wantState)
		}
	}
}

func TestStorableBodyText(t *testing.T) {
	const r = "�"
	long := append([]byte(strings.Repeat("x", 262_142)), 0xE2, 0x82)
	cases := []struct {
		name string
		in   []byte
		want string
	}{
		{"invalid lead", []byte{0xC3, 0x28}, r + "("},
		{"truncated sequence at end", []byte("ok\xE2\x82"), "ok" + r + r},
		{"encoded surrogate", []byte{0xED, 0xA0, 0x80}, r + r + r},
		{"NUL", []byte{0x61, 0x00, 0x62}, "a" + r + "b"},
		{"existing replacement character", []byte{0xEF, 0xBF, 0xBD}, r},
		{"overlong", []byte{0xC0, 0xAF}, r + r},
		{"above U+10FFFF", []byte{0xF4, 0x90, 0x80, 0x80}, r + r + r + r},
		{"full kept body cut mid-rune", long, strings.Repeat("x", 262_142) + r + r},
		{"valid multi-byte", []byte("héllo 世界"), "héllo 世界"},
		{"empty", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := storableBodyText(tc.in)
			if got != tc.want {
				t.Fatalf("storableBodyText() = %q, want %q", truncateForMessage(got), truncateForMessage(tc.want))
			}
			if !utf8.ValidString(got) || strings.ContainsRune(got, 0) {
				t.Fatalf("storableBodyText() = %q is not storable text", truncateForMessage(got))
			}
		})
	}
	if got := storableBodyText([]byte{0xEF, 0xBF, 0xBD}); utf8.RuneCountInString(got) != 1 {
		t.Fatalf("existing U+FFFD became %d runes, want 1", utf8.RuneCountInString(got))
	}
}

func truncateForMessage(s string) string {
	const limit = 80
	if len(s) <= limit {
		return s
	}
	return s[:limit] + "…"
}

func TestEncodeResultPayload(t *testing.T) {
	exact := []struct {
		name   string
		result executionResult
		want   string
	}{
		{
			"answered JSON body stored as text",
			executionResult{outcome: executionSucceeded, tries: 1, statusCode: 200, body: []byte(`{"id":42}`)},
			`{"status_code":200,"body":"{\"id\":42}","body_truncated":false}`,
		},
		{
			"empty body",
			executionResult{outcome: executionSucceeded, tries: 1, statusCode: 204},
			`{"status_code":204,"body":"","body_truncated":false}`,
		},
		{
			"truncated",
			executionResult{outcome: executionSucceeded, tries: 1, statusCode: 200, body: []byte("abc"), truncated: true},
			`{"status_code":200,"body":"abc","body_truncated":true}`,
		},
		{"no-op success", executionResult{outcome: executionSucceeded}, `{}`},
	}
	for _, tc := range exact {
		t.Run(tc.name, func(t *testing.T) {
			got, err := encodeResultPayload(tc.result)
			if err != nil {
				t.Fatalf("encodeResultPayload() error = %v", err)
			}
			if got != tc.want {
				t.Fatalf("encodeResultPayload() = %s, want %s", got, tc.want)
			}
		})
	}

	decoded := []struct {
		name string
		body []byte
	}{
		{"non-JSON body", []byte("<b>hi</b>")},
		{"NUL and invalid bytes", []byte("a\x00b\xC3\x28\xED\xA0\x80")},
	}
	for _, tc := range decoded {
		t.Run(tc.name, func(t *testing.T) {
			got, err := encodeResultPayload(executionResult{
				outcome: executionSucceeded, tries: 2, statusCode: 200, body: tc.body,
				reason: errCommitFakeUnrelated,
			})
			if err != nil {
				t.Fatalf("encodeResultPayload() error = %v", err)
			}
			var back map[string]any
			if err := json.Unmarshal([]byte(got), &back); err != nil {
				t.Fatalf("output %s is not JSON: %v", got, err)
			}
			if body, _ := back["body"].(string); body != storableBodyText(tc.body) {
				t.Fatalf("decoded body = %q, want %q", body, storableBodyText(tc.body))
			}
			if len(back) != 3 || strings.Contains(got, "tries") || strings.Contains(got, "reason") {
				t.Fatalf("output %s has members beyond status_code, body and body_truncated", got)
			}
		})
	}
}

// assertCommitStatements fails unless connector recorded exactly queries, in order.
func assertCommitStatements(t *testing.T, connector *renewalFakeConnector, queries ...string) []recordedStatement {
	t.Helper()
	stmts := connector.recorded()
	got := make([]string, len(stmts))
	for i, s := range stmts {
		got[i] = s.query
	}
	if len(queries) == 0 {
		queries = []string{}
	}
	if !reflect.DeepEqual(got, queries) {
		t.Fatalf("recorded statements:\n%q\nwant:\n%q", got, queries)
	}
	return stmts
}

// assertCommitErrorClean fails unless err's text has the expected prefix and contains neither the
// Lease token nor the result JSON.
func assertCommitErrorClean(t *testing.T, err error, state task.State) {
	t.Helper()
	text := err.Error()
	if prefix := "worker: commit: " + string(state) + ": "; !strings.HasPrefix(text, prefix) {
		t.Fatalf("error %q does not start with %q", text, prefix)
	}
	for _, secret := range []string{testCommitLease.token, testResultJSON} {
		if strings.Contains(text, secret) {
			t.Fatalf("error %q reveals a secret", text)
		}
	}
}

var (
	errCommitFakeStatement    = errors.New("fake: commit statement failed")
	errCommitFakeRowsAffected = errors.New("fake: rows affected failed")
	errCommitFakeUnrelated    = errors.New("fake: unrelated driver error")
	errCommitFakeBegin        = errors.New("fake: begin failed")
	errCommitFakeCommit       = errors.New("fake: commit failed")
	errCommitFakeRollback     = errors.New("fake: rollback failed")
)

// successTransactionStatements is the statement sequence of a committed success transaction
// (021/FR-007): the success update, then the three DAG evaluation statements.
var successTransactionStatements = []string{
	successCommitStatement, workflowLockStatement, eligibilityStatement, workflowCompletionStatement,
}

// terminalTransactionStatements is the statement sequence of a committed terminal transaction
// (022/FR-007): the terminal update, then the three failure evaluation statements.
var terminalTransactionStatements = []string{
	terminalCommitStatement, workflowLockStatement, failureCascadeStatement, workflowFailureStatement,
}

// commitTxCase is one commit-transaction case on the renewal fake. respond answers each commit
// statement; nil means one row each.
type commitTxCase struct {
	name                             string
	respond                          func(call int, query string, cancel context.CancelFunc) commitResponse
	beginErr, commitErr, rollbackErr error
	wantQueries                      []string
	wantCounts                       renewalFakeCounts // connects ignored
	checkRollback                    bool
	wantOutcome                      commitOutcome
	wantErrs                         []error
	wantNilErr                       bool
	// wantPrefix, if set, is the error text's required prefix.
	wantPrefix string
	// wantContains, if set, is text the error must contain, such as a joined rollback error's prefix.
	wantContains string
}

// successRows answers the success update with updateRows and every evaluation statement with one
// row.
func successRows(updateRows int64) func(int, string, context.CancelFunc) commitResponse {
	return func(_ int, query string, _ context.CancelFunc) commitResponse {
		if query == successCommitStatement {
			return commitResponse{rowsAffected: updateRows}
		}
		return commitResponse{rowsAffected: 1}
	}
}

// terminalRows answers the terminal update with updateRows and every evaluation statement with one
// row.
func terminalRows(updateRows int64) func(int, string, context.CancelFunc) commitResponse {
	return commitAnswer(terminalCommitStatement, commitResponse{rowsAffected: updateRows})
}

// commitAnswer answers query with answer and every other commit statement with one row.
func commitAnswer(query string, answer commitResponse) func(int, string, context.CancelFunc) commitResponse {
	return func(_ int, q string, _ context.CancelFunc) commitResponse {
		if q == query {
			return answer
		}
		return commitResponse{rowsAffected: 1}
	}
}

// runCommitTxCase runs cf at attempt 1 against the renewal fake set up by tc and checks tc's
// expectations, labelling errors with cf.state.
func runCommitTxCase(t *testing.T, cf commitFunc, tc commitTxCase) {
	t.Helper()
	sqlDB, connector := newRenewalFakeDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	connector.mu.Lock()
	connector.beginErr, connector.commitErr, connector.rollbackErr = tc.beginErr, tc.commitErr, tc.rollbackErr
	connector.mu.Unlock()
	if tc.respond != nil {
		connector.setCommitRespond(func(call int, query string) commitResponse {
			return tc.respond(call, query, cancel)
		})
	}

	outcome, err := cf.fn(ctx, sqlDB, testCommitLease, 1)
	if outcome != tc.wantOutcome {
		t.Fatalf("outcome = %q, want %q (err %v)", outcome, tc.wantOutcome, err)
	}
	if tc.wantNilErr != (err == nil) {
		t.Fatalf("error = %v, want nil: %v", err, tc.wantNilErr)
	}
	for _, want := range tc.wantErrs {
		if !errors.Is(err, want) {
			t.Fatalf("error %v does not match %v", err, want)
		}
	}
	if err != nil {
		assertCommitErrorClean(t, err, cf.state)
		if tc.wantPrefix != "" && !strings.HasPrefix(err.Error(), tc.wantPrefix) {
			t.Fatalf("error %q does not start with %q", err, tc.wantPrefix)
		}
		if tc.wantContains != "" && !strings.Contains(err.Error(), tc.wantContains) {
			t.Fatalf("error %q does not contain %q", err, tc.wantContains)
		}
	}
	assertCommitStatements(t, connector, tc.wantQueries...)
	c := connector.counts()
	if c.begins != tc.wantCounts.begins || c.commits != tc.wantCounts.commits {
		t.Fatalf("counts = %+v, want begins %d commits %d", c, tc.wantCounts.begins, tc.wantCounts.commits)
	}
	if tc.checkRollback && c.rollbacks != tc.wantCounts.rollbacks {
		t.Fatalf("rollbacks = %d, want %d", c.rollbacks, tc.wantCounts.rollbacks)
	}
}

func TestCommitSuccess_Outcomes(t *testing.T) {
	update := []string{successCommitStatement}
	committedCounts := renewalFakeCounts{begins: 1, commits: 1}
	rolledBack := renewalFakeCounts{begins: 1, rollbacks: 1}
	statementErr := commitAnswer(successCommitStatement, commitResponse{err: errCommitFakeStatement})
	rowsAffectedErr := commitAnswer(successCommitStatement,
		commitResponse{rowsAffected: 1, rowsAffectedErr: errCommitFakeRowsAffected})
	cases := []commitTxCase{
		{
			name: "one row", respond: successRows(1),
			wantQueries: successTransactionStatements, wantCounts: committedCounts, checkRollback: true,
			wantOutcome: commitCommitted, wantNilErr: true,
		},
		{
			name: "zero rows", respond: successRows(0),
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitRejected, wantNilErr: true,
		},
		{
			name: "zero rows, rollback fails", respond: successRows(0), rollbackErr: errCommitFakeRollback,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitRejected, wantErrs: []error{errCommitFakeRollback},
			wantPrefix: "worker: commit: Succeeded: rollback: ",
		},
		{
			name: "two rows", respond: successRows(2),
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errUnexpectedCommitRowCount},
		},
		{
			name: "two rows, rollback fails", respond: successRows(2), rollbackErr: errCommitFakeRollback,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errUnexpectedCommitRowCount, errCommitFakeRollback},
		},
		{
			name: "statement error", respond: statementErr,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeStatement},
			wantPrefix: "worker: commit: Succeeded: update: ",
		},
		{
			name: "statement error, rollback fails", respond: statementErr, rollbackErr: errCommitFakeRollback,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeStatement, errCommitFakeRollback},
		},
		{
			name: "rows affected error", respond: rowsAffectedErr,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeRowsAffected},
			wantPrefix: "worker: commit: Succeeded: rows affected: ",
		},
		{
			name: "cancelled mid-statement",
			respond: func(_ int, _ string, cancel context.CancelFunc) commitResponse {
				return commitResponse{err: errCommitFakeUnrelated, hook: func(context.Context) { cancel() }}
			},
			// database/sql may roll back on cancellation itself, so the rollback count is not exact.
			wantQueries: update, wantCounts: renewalFakeCounts{begins: 1}, checkRollback: false,
			wantOutcome: commitFailed, wantErrs: []error{context.Canceled, errCommitFakeUnrelated},
		},
		{
			name: "begin error", beginErr: errCommitFakeBegin,
			wantQueries: nil, wantCounts: renewalFakeCounts{begins: 1}, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeBegin},
			wantPrefix: "worker: commit: Succeeded: begin: ",
		},
		{
			name: "commit error", respond: successRows(1), commitErr: errCommitFakeCommit,
			wantQueries: successTransactionStatements, wantCounts: committedCounts, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeCommit},
			wantPrefix: "worker: commit: Succeeded: commit: ",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { runCommitTxCase(t, successCommitFunc(), tc) })
	}
}

func TestCommitSuccess_EvaluationFailures(t *testing.T) {
	for i, step := range evaluationSteps {
		query := evaluationStatements[i]
		wantQueries := successTransactionStatements[:i+2]
		for _, kind := range []struct {
			name     string
			answer   commitResponse
			injected error
			suffix   string
		}{
			{"statement error", commitResponse{err: errCommitFakeStatement}, errCommitFakeStatement, ": "},
			{
				"rows affected error",
				commitResponse{rowsAffected: 1, rowsAffectedErr: errCommitFakeRowsAffected},
				errCommitFakeRowsAffected,
				" rows affected: ",
			},
		} {
			for _, rollbackErr := range []error{nil, errCommitFakeRollback} {
				name := step + "/" + kind.name
				wantErrs := []error{kind.injected}
				if rollbackErr != nil {
					name += ", rollback fails"
					wantErrs = append(wantErrs, rollbackErr)
				}
				t.Run(name, func(t *testing.T) {
					runCommitTxCase(t, successCommitFunc(), commitTxCase{
						name: name, respond: commitAnswer(query, kind.answer), rollbackErr: rollbackErr,
						wantQueries: wantQueries, wantCounts: renewalFakeCounts{begins: 1, rollbacks: 1}, checkRollback: true,
						wantOutcome: commitFailed, wantErrs: wantErrs,
						wantPrefix: "worker: commit: Succeeded: evaluate: worker: DAG evaluation: " + step + kind.suffix,
					})
				})
			}
		}
	}
}

func TestCommitSuccess_EvaluationRowCounts(t *testing.T) {
	invalid := []struct {
		name        string
		query       string
		rows        int64
		wantQueries []string
	}{
		{"lock 0", workflowLockStatement, 0, successTransactionStatements[:2]},
		{"lock 2", workflowLockStatement, 2, successTransactionStatements[:2]},
		{"completion 2", workflowCompletionStatement, 2, successTransactionStatements},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			runCommitTxCase(t, successCommitFunc(), commitTxCase{
				name: tc.name, respond: commitAnswer(tc.query, commitResponse{rowsAffected: tc.rows}),
				wantQueries: tc.wantQueries, wantCounts: renewalFakeCounts{begins: 1, rollbacks: 1}, checkRollback: true,
				wantOutcome: commitFailed, wantErrs: []error{errUnexpectedEvaluationRowCount},
				wantPrefix: "worker: commit: Succeeded: evaluate: worker: DAG evaluation: ",
			})
		})
	}
	for _, eligible := range []int64{0, 1, 7} {
		for _, completed := range []int64{0, 1} {
			name := "eligibility " + strconv.FormatInt(eligible, 10) + ", completion " + strconv.FormatInt(completed, 10)
			t.Run(name, func(t *testing.T) {
				runCommitTxCase(t, successCommitFunc(), commitTxCase{
					name: name,
					respond: func(_ int, query string, _ context.CancelFunc) commitResponse {
						switch query {
						case eligibilityStatement:
							return commitResponse{rowsAffected: eligible}
						case workflowCompletionStatement:
							return commitResponse{rowsAffected: completed}
						default:
							return commitResponse{rowsAffected: 1}
						}
					},
					wantQueries: successTransactionStatements, wantCounts: renewalFakeCounts{begins: 1, commits: 1}, checkRollback: true,
					wantOutcome: commitCommitted, wantNilErr: true,
				})
			})
		}
	}
}

// terminalCommitFunc is the terminal commit as a commitFunc.
func terminalCommitFunc() commitFunc {
	return commitFunc{name: "terminal", state: task.StateFailed, fn: commitTerminal}
}

func TestCommitTerminal_Outcomes(t *testing.T) {
	update := []string{terminalCommitStatement}
	committedCounts := renewalFakeCounts{begins: 1, commits: 1}
	rolledBack := renewalFakeCounts{begins: 1, rollbacks: 1}
	const rollbackPrefix = "worker: commit: Failed: rollback: "
	statementErr := commitAnswer(terminalCommitStatement, commitResponse{err: errCommitFakeStatement})
	rowsAffectedErr := commitAnswer(terminalCommitStatement,
		commitResponse{rowsAffected: 1, rowsAffectedErr: errCommitFakeRowsAffected})
	cases := []commitTxCase{
		{
			name: "one row", respond: terminalRows(1),
			wantQueries: terminalTransactionStatements, wantCounts: committedCounts, checkRollback: true,
			wantOutcome: commitCommitted, wantNilErr: true,
		},
		{
			name: "zero rows", respond: terminalRows(0),
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitRejected, wantNilErr: true,
		},
		{
			name: "zero rows, rollback fails", respond: terminalRows(0), rollbackErr: errCommitFakeRollback,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitRejected, wantErrs: []error{errCommitFakeRollback},
			wantPrefix: rollbackPrefix,
		},
		{
			name: "two rows", respond: terminalRows(2),
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errUnexpectedCommitRowCount},
			wantPrefix: "worker: commit: Failed: rows affected: ",
		},
		{
			name: "two rows, rollback fails", respond: terminalRows(2), rollbackErr: errCommitFakeRollback,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errUnexpectedCommitRowCount, errCommitFakeRollback},
			wantContains: rollbackPrefix,
		},
		{
			name: "statement error", respond: statementErr,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeStatement},
			wantPrefix: "worker: commit: Failed: update: ",
		},
		{
			name: "statement error, rollback fails", respond: statementErr, rollbackErr: errCommitFakeRollback,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeStatement, errCommitFakeRollback},
			wantContains: rollbackPrefix,
		},
		{
			name: "rows affected error", respond: rowsAffectedErr,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeRowsAffected},
			wantPrefix: "worker: commit: Failed: rows affected: ",
		},
		{
			name: "rows affected error, rollback fails", respond: rowsAffectedErr, rollbackErr: errCommitFakeRollback,
			wantQueries: update, wantCounts: rolledBack, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeRowsAffected, errCommitFakeRollback},
			wantContains: rollbackPrefix,
		},
		{
			name: "cancelled mid-statement",
			respond: func(_ int, _ string, cancel context.CancelFunc) commitResponse {
				return commitResponse{err: errCommitFakeUnrelated, hook: func(context.Context) { cancel() }}
			},
			// database/sql may roll back on cancellation itself, so the rollback count is not exact.
			wantQueries: update, wantCounts: renewalFakeCounts{begins: 1}, checkRollback: false,
			wantOutcome: commitFailed, wantErrs: []error{context.Canceled, errCommitFakeUnrelated},
		},
		{
			name: "begin error", beginErr: errCommitFakeBegin,
			wantQueries: nil, wantCounts: renewalFakeCounts{begins: 1}, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeBegin},
			wantPrefix: "worker: commit: Failed: begin: ",
		},
		{
			name: "commit error", respond: terminalRows(1), commitErr: errCommitFakeCommit,
			wantQueries: terminalTransactionStatements, wantCounts: committedCounts, checkRollback: true,
			wantOutcome: commitFailed, wantErrs: []error{errCommitFakeCommit},
			wantPrefix: "worker: commit: Failed: commit: ",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { runCommitTxCase(t, terminalCommitFunc(), tc) })
	}
}

// ---------------------------------------------------------------------------
// TC-142: a failure evaluation error or bad row count inside the terminal transaction rolls it back
// and reports failed, naming the step; valid cascade counts commit (022/FR-007, FR-013).
// ---------------------------------------------------------------------------

func TestCommitTerminal_EvaluationFailures(t *testing.T) {
	for i, step := range failureEvaluationSteps {
		query := failureEvaluationStatements[i]
		wantQueries := terminalTransactionStatements[:i+2]
		for _, kind := range []struct {
			name     string
			answer   commitResponse
			injected error
			suffix   string
		}{
			{"statement error", commitResponse{err: errCommitFakeStatement}, errCommitFakeStatement, ": "},
			{
				"rows affected error",
				commitResponse{rowsAffected: 1, rowsAffectedErr: errCommitFakeRowsAffected},
				errCommitFakeRowsAffected,
				" rows affected: ",
			},
		} {
			for _, rollbackErr := range []error{nil, errCommitFakeRollback} {
				name := step + "/" + kind.name
				wantErrs := []error{kind.injected}
				wantContains := ""
				if rollbackErr != nil {
					name += ", rollback fails"
					wantErrs = append(wantErrs, rollbackErr)
					wantContains = "worker: commit: Failed: rollback: "
				}
				t.Run(name, func(t *testing.T) {
					runCommitTxCase(t, terminalCommitFunc(), commitTxCase{
						name: name, respond: commitAnswer(query, kind.answer), rollbackErr: rollbackErr,
						wantQueries: wantQueries, wantCounts: renewalFakeCounts{begins: 1, rollbacks: 1}, checkRollback: true,
						wantOutcome: commitFailed, wantErrs: wantErrs,
						wantPrefix:   "worker: commit: Failed: evaluate: worker: DAG evaluation: " + step + kind.suffix,
						wantContains: wantContains,
					})
				})
			}
		}
	}
}

func TestCommitTerminal_EvaluationRowCounts(t *testing.T) {
	invalid := []struct {
		name        string
		query       string
		rows        int64
		step        string
		wantQueries []string
	}{
		{"lock 0", workflowLockStatement, 0, "workflow lock", terminalTransactionStatements[:2]},
		{"lock 2", workflowLockStatement, 2, "workflow lock", terminalTransactionStatements[:2]},
		{"cascade -1", failureCascadeStatement, -1, "cascade", terminalTransactionStatements[:3]},
		{"workflow failure 0", workflowFailureStatement, 0, "workflow failure", terminalTransactionStatements},
		{"workflow failure 2", workflowFailureStatement, 2, "workflow failure", terminalTransactionStatements},
	}
	for _, tc := range invalid {
		for _, rollbackErr := range []error{nil, errCommitFakeRollback} {
			name := tc.name
			wantErrs := []error{errUnexpectedEvaluationRowCount}
			wantContains := ""
			if rollbackErr != nil {
				name += ", rollback fails"
				wantErrs = append(wantErrs, rollbackErr)
				wantContains = "worker: commit: Failed: rollback: "
			}
			t.Run(name, func(t *testing.T) {
				runCommitTxCase(t, terminalCommitFunc(), commitTxCase{
					name: name, respond: commitAnswer(tc.query, commitResponse{rowsAffected: tc.rows}), rollbackErr: rollbackErr,
					wantQueries: tc.wantQueries, wantCounts: renewalFakeCounts{begins: 1, rollbacks: 1}, checkRollback: true,
					wantOutcome: commitFailed, wantErrs: wantErrs,
					wantPrefix:   "worker: commit: Failed: evaluate: worker: DAG evaluation: " + tc.step + " rows affected: ",
					wantContains: wantContains,
				})
			})
		}
	}
	for _, cascaded := range []int64{0, 1, 5} {
		name := "cascade " + strconv.FormatInt(cascaded, 10)
		t.Run(name, func(t *testing.T) {
			runCommitTxCase(t, terminalCommitFunc(), commitTxCase{
				name: name, respond: commitAnswer(failureCascadeStatement, commitResponse{rowsAffected: cascaded}),
				wantQueries: terminalTransactionStatements, wantCounts: renewalFakeCounts{begins: 1, commits: 1}, checkRollback: true,
				wantOutcome: commitCommitted, wantNilErr: true,
			})
		})
	}
}

func TestCommit_ParametersInTDDOrder(t *testing.T) {
	l := testCommitLease
	t.Run("success", func(t *testing.T) {
		sqlDB, connector := newRenewalFakeDB(t)
		if _, err := commitSuccess(t.Context(), sqlDB, l, 1, testResultJSON); err != nil {
			t.Fatalf("commitSuccess() error = %v", err)
		}
		stmts := assertCommitStatements(t, connector, successTransactionStatements...)
		want := []driver.Value{testResultJSON, l.taskID, l.token, l.workerIdentity}
		if !reflect.DeepEqual(stmts[0].args, want) {
			t.Fatalf("args = %#v, want %#v", stmts[0].args, want)
		}
	})
	for _, tc := range []struct {
		attempt int
		minutes int64
	}{{1, 2}, {3, 8}} {
		t.Run("retry", func(t *testing.T) {
			sqlDB, connector := newRenewalFakeDB(t)
			if _, err := commitRetry(t.Context(), sqlDB, l, tc.attempt); err != nil {
				t.Fatalf("commitRetry() error = %v", err)
			}
			stmts := assertCommitStatements(t, connector, retryCommitStatement, notifyEligibleStatement)
			if want := []driver.Value{l.taskID, l.token, l.workerIdentity, tc.minutes}; !reflect.DeepEqual(stmts[0].args, want) {
				t.Fatalf("update args = %#v, want %#v", stmts[0].args, want)
			}
			if want := []driver.Value{l.taskID}; !reflect.DeepEqual(stmts[1].args, want) {
				t.Fatalf("notify args = %#v, want %#v", stmts[1].args, want)
			}
		})
	}
	t.Run("terminal", func(t *testing.T) {
		sqlDB, connector := newRenewalFakeDB(t)
		if _, err := commitTerminal(t.Context(), sqlDB, l, 3); err != nil {
			t.Fatalf("commitTerminal() error = %v", err)
		}
		stmts := assertCommitStatements(t, connector, terminalTransactionStatements...)
		if want := []driver.Value{l.taskID, l.token, l.workerIdentity}; !reflect.DeepEqual(stmts[0].args, want) {
			t.Fatalf("update args = %#v, want %#v", stmts[0].args, want)
		}
	})
}

func TestCommit_RejectsInvalidInput(t *testing.T) {
	longIdentity := strings.Repeat("é", 256)
	cases := []struct {
		name    string
		nilDS   bool
		l       lease
		attempt int
		wantMsg string
	}{
		{"nil Datastore", true, testCommitLease, 1, "Datastore handle is nil"},
		{"empty Task id", false, lease{token: "lease-token-1", workerIdentity: testWorkerIdentity}, 1, "Task id is empty"},
		{"empty token", false, lease{taskID: "task-1", workerIdentity: testWorkerIdentity}, 1, "Lease token is empty"},
		{"blank identity", false, lease{taskID: "task-1", token: "lease-token-1", workerIdentity: "   "}, 1, "Worker identity is empty"},
		{
			"identity too long", false,
			lease{taskID: "task-1", token: "lease-token-1", workerIdentity: longIdentity},
			1,
			"Worker identity exceeds 255 characters (got 256)",
		},
		{"attempt count 0", false, testCommitLease, 0, "attempt count must be greater than 0 (got 0)"},
		{"attempt count -1", false, testCommitLease, -1, "attempt count must be greater than 0 (got -1)"},
	}
	for _, cf := range allCommitFuncs() {
		for _, tc := range cases {
			for _, ctxCase := range []struct {
				name string
				ctx  func(t *testing.T) context.Context
			}{
				{"live context", func(t *testing.T) context.Context { t.Helper(); return t.Context() }},
				{"cancelled context", func(*testing.T) context.Context { return cancelledContext() }},
			} {
				t.Run(cf.name+"/"+tc.name+"/"+ctxCase.name, func(t *testing.T) {
					sqlDB, connector := newRenewalFakeDB(t)
					var ds commitDatastore = sqlDB
					if tc.nilDS {
						ds = nil
					}
					outcome, err := cf.fn(ctxCase.ctx(t), ds, tc.l, tc.attempt)
					if outcome != commitFailed || !errors.Is(err, errInvalidCommitInput) {
						t.Fatalf("got (%q, %v), want failed with errInvalidCommitInput", outcome, err)
					}
					if want := errInvalidCommitInput.Error() + ": " + tc.wantMsg; err.Error() != want {
						t.Fatalf("error = %q, want %q", err.Error(), want)
					}
					if strings.Contains(err.Error(), "lease-token-1") {
						t.Fatalf("error %q reveals the token", err)
					}
					if c := connector.counts(); c.connects != 0 {
						t.Fatalf("connects = %d, want 0", c.connects)
					}
					assertCommitStatements(t, connector)
				})
			}
		}
	}
}

func TestCommit_ContextAlreadyDone(t *testing.T) {
	for _, cf := range allCommitFuncs() {
		t.Run(cf.name, func(t *testing.T) {
			sqlDB, connector := newRenewalFakeDB(t)
			outcome, err := cf.fn(cancelledContext(), sqlDB, testCommitLease, 1)
			if outcome != commitFailed || !errors.Is(err, context.Canceled) {
				t.Fatalf("got (%q, %v), want failed matching context.Canceled", outcome, err)
			}
			assertCommitErrorClean(t, err, cf.state)
			if c := connector.counts(); c.connects != 0 || c.begins != 0 {
				t.Fatalf("counts = %+v, want no connection and no begin", c)
			}
			assertCommitStatements(t, connector)
		})
	}
}

func TestBackoffMinutes_ExactOrFails(t *testing.T) {
	for n := 1; n <= maxBackoffExponent; n++ {
		got, err := backoffMinutes(n)
		if err != nil || got != int64(1)<<n {
			t.Fatalf("backoffMinutes(%d) = (%d, %v), want (%d, nil)", n, got, err, int64(1)<<n)
		}
	}
	for n, want := range map[int]int64{1: 2, 2: 4, 3: 8, 37: 137_438_953_472} {
		if got, _ := backoffMinutes(n); got != want {
			t.Fatalf("backoffMinutes(%d) = %d, want %d", n, got, want)
		}
	}
	for _, n := range []int{0, -1, math.MinInt, 38, math.MaxInt} {
		got, err := backoffMinutes(n)
		if got != 0 || !errors.Is(err, errBackoffNotRepresentable) {
			t.Fatalf("backoffMinutes(%d) = (%d, %v), want (0, errBackoffNotRepresentable)", n, got, err)
		}
		if !strings.Contains(err.Error(), "(attempt count "+strconv.Itoa(n)+")") {
			t.Fatalf("error %q does not name attempt count %d", err, n)
		}
	}
}

func TestCommitRetry_Sequence(t *testing.T) {
	type fakeSetup struct {
		respond                          func(call int, query string, cancel context.CancelFunc) commitResponse
		beginErr, commitErr, rollbackErr error
	}
	rows := func(n int64) func(int, string, context.CancelFunc) commitResponse {
		return func(int, string, context.CancelFunc) commitResponse { return commitResponse{rowsAffected: n} }
	}
	cases := []struct {
		name          string
		setup         fakeSetup
		wantQueries   []string
		wantCounts    renewalFakeCounts // connects ignored
		checkRollback bool
		wantOutcome   commitOutcome
		wantErrs      []error
		wantNilErr    bool
	}{
		{
			"one row",
			fakeSetup{respond: rows(1)},
			[]string{retryCommitStatement, notifyEligibleStatement},
			renewalFakeCounts{begins: 1, commits: 1},
			true,
			commitCommitted, nil, true,
		},
		{
			"zero rows",
			fakeSetup{respond: rows(0)},
			[]string{retryCommitStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitRejected, nil, true,
		},
		{
			"zero rows, rollback fails",
			fakeSetup{respond: rows(0), rollbackErr: errCommitFakeRollback},
			[]string{retryCommitStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitRejected,
			[]error{errCommitFakeRollback},
			false,
		},
		{
			"two rows",
			fakeSetup{respond: rows(2)},
			[]string{retryCommitStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitFailed,
			[]error{errUnexpectedCommitRowCount},
			false,
		},
		{
			"begin error",
			fakeSetup{beginErr: errCommitFakeBegin},
			nil,
			renewalFakeCounts{begins: 1},
			true,
			commitFailed,
			[]error{errCommitFakeBegin},
			false,
		},
		{
			"update error",
			fakeSetup{respond: func(int, string, context.CancelFunc) commitResponse {
				return commitResponse{err: errCommitFakeStatement}
			}},
			[]string{retryCommitStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitFailed,
			[]error{errCommitFakeStatement},
			false,
		},
		{
			"update error, rollback fails",
			fakeSetup{respond: func(int, string, context.CancelFunc) commitResponse {
				return commitResponse{err: errCommitFakeStatement}
			}, rollbackErr: errCommitFakeRollback},
			[]string{retryCommitStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitFailed,
			[]error{errCommitFakeStatement, errCommitFakeRollback},
			false,
		},
		{
			"rows affected error",
			fakeSetup{respond: func(int, string, context.CancelFunc) commitResponse {
				return commitResponse{rowsAffected: 1, rowsAffectedErr: errCommitFakeRowsAffected}
			}},
			[]string{retryCommitStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitFailed,
			[]error{errCommitFakeRowsAffected},
			false,
		},
		{
			"rows affected error, rollback fails",
			fakeSetup{respond: func(int, string, context.CancelFunc) commitResponse {
				return commitResponse{rowsAffected: 1, rowsAffectedErr: errCommitFakeRowsAffected}
			}, rollbackErr: errCommitFakeRollback},
			[]string{retryCommitStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitFailed,
			[]error{errCommitFakeRowsAffected, errCommitFakeRollback},
			false,
		},
		{
			"notify error",
			fakeSetup{respond: func(call int, _ string, _ context.CancelFunc) commitResponse {
				if call == 2 {
					return commitResponse{err: errCommitFakeStatement}
				}
				return commitResponse{rowsAffected: 1}
			}},
			[]string{retryCommitStatement, notifyEligibleStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitFailed,
			[]error{errCommitFakeStatement},
			false,
		},
		{
			"notify error, rollback fails",
			fakeSetup{respond: func(call int, _ string, _ context.CancelFunc) commitResponse {
				if call == 2 {
					return commitResponse{err: errCommitFakeStatement}
				}
				return commitResponse{rowsAffected: 1}
			}, rollbackErr: errCommitFakeRollback},
			[]string{retryCommitStatement, notifyEligibleStatement},
			renewalFakeCounts{begins: 1, rollbacks: 1},
			true,
			commitFailed,
			[]error{errCommitFakeStatement, errCommitFakeRollback},
			false,
		},
		{
			"commit error",
			fakeSetup{respond: rows(1), commitErr: errCommitFakeCommit},
			[]string{retryCommitStatement, notifyEligibleStatement},
			renewalFakeCounts{begins: 1, commits: 1},
			true,
			commitFailed,
			[]error{errCommitFakeCommit},
			false,
		},
		{
			"cancelled mid-update",
			fakeSetup{respond: func(_ int, _ string, cancel context.CancelFunc) commitResponse {
				return commitResponse{err: errCommitFakeUnrelated, hook: func(context.Context) { cancel() }}
			}},
			[]string{retryCommitStatement},
			renewalFakeCounts{begins: 1},
			false,
			commitFailed,
			[]error{context.Canceled},
			false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sqlDB, connector := newRenewalFakeDB(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			connector.mu.Lock()
			connector.beginErr, connector.commitErr, connector.rollbackErr = tc.setup.beginErr, tc.setup.commitErr, tc.setup.rollbackErr
			connector.mu.Unlock()
			if tc.setup.respond != nil {
				connector.setCommitRespond(func(call int, query string) commitResponse {
					return tc.setup.respond(call, query, cancel)
				})
			}

			outcome, err := commitRetry(ctx, sqlDB, testCommitLease, 1)
			if outcome != tc.wantOutcome {
				t.Fatalf("outcome = %q, want %q (err %v)", outcome, tc.wantOutcome, err)
			}
			if tc.wantNilErr != (err == nil) {
				t.Fatalf("error = %v, want nil: %v", err, tc.wantNilErr)
			}
			for _, want := range tc.wantErrs {
				if !errors.Is(err, want) {
					t.Fatalf("error %v does not match %v", err, want)
				}
			}
			if err != nil {
				assertCommitErrorClean(t, err, task.StateEligible)
				if strings.Contains(err.Error(), "minute") || strings.Contains(err.Error(), "2026") {
					t.Fatalf("error %q contains a time value", err)
				}
			}
			assertCommitStatements(t, connector, tc.wantQueries...)
			c := connector.counts()
			if c.begins != tc.wantCounts.begins || c.commits != tc.wantCounts.commits {
				t.Fatalf("counts = %+v, want begins %d commits %d", c, tc.wantCounts.begins, tc.wantCounts.commits)
			}
			if tc.checkRollback && c.rollbacks != tc.wantCounts.rollbacks {
				t.Fatalf("rollbacks = %d, want %d", c.rollbacks, tc.wantCounts.rollbacks)
			}
		})
	}
}

func TestCommitRetry_BackoffNotRepresentable(t *testing.T) {
	sqlDB, connector := newRenewalFakeDB(t)
	outcome, err := commitRetry(t.Context(), sqlDB, testCommitLease, 38)
	if outcome != commitFailed || !errors.Is(err, errBackoffNotRepresentable) {
		t.Fatalf("got (%q, %v), want failed matching errBackoffNotRepresentable", outcome, err)
	}
	assertCommitErrorClean(t, err, task.StateEligible)
	if c := connector.counts(); c.connects != 0 || c.begins != 0 {
		t.Fatalf("counts = %+v, want no connection and no begin", c)
	}
	assertCommitStatements(t, connector)
}
