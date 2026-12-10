package worker

import (
	"context"
	"database/sql/driver"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// ---------------------------------------------------------------------------
// TC-89: the claim operation (outcomes, statement, transaction, context, inputs).
// TC-90: Worker identity.
// ---------------------------------------------------------------------------

const testWorkerIdentity = "test-host-ABCDEFGHIJKLMNOPQRSTUVWXYZ"

var (
	v4UUIDPattern         = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	identitySuffixPattern = regexp.MustCompile(`^[A-Z2-7]{26}$`)
	whitespaceRun         = regexp.MustCompile(`\s+`)
)

func collapseWhitespace(s string) string {
	return strings.TrimSpace(whitespaceRun.ReplaceAllString(s, " "))
}

// tddClaimStatement extracts the SQL block under "## 3. Atomic Claim Operation" from docs/07,
// without BEGIN;, COMMIT; and the trailing semicolon.
func tddClaimStatement(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../docs/07_technical_design_document.md")
	if err != nil {
		t.Fatalf("read TDD: %v", err)
	}
	doc := string(raw)
	_, section, ok := strings.Cut(doc, "## 3. Atomic Claim Operation")
	if !ok {
		t.Fatal("TDD §3 heading not found")
	}
	_, block, ok := strings.Cut(section, "```sql")
	if !ok {
		t.Fatal("TDD §3 SQL block not found")
	}
	block, _, ok = strings.Cut(block, "```")
	if !ok {
		t.Fatal("TDD §3 SQL block not terminated")
	}
	block = strings.Replace(block, "BEGIN;", "", 1)
	block = strings.Replace(block, "COMMIT;", "", 1)
	block = strings.TrimSpace(block)
	return strings.TrimSuffix(block, ";")
}

func TestClaimTask_StatementMatchesTDD(t *testing.T) {
	connector := newClaimFakeConnector()
	if _, _, err := claimTask(t.Context(), newClaimFakeDB(t, connector), testWorkerIdentity, 30); err != nil {
		t.Fatalf("claimTask() error = %v", err)
	}
	stmts := connector.recorded()
	if len(stmts) != 1 || stmts[0].query != claimStatement {
		t.Fatalf("recorded statements %+v, want exactly claimStatement", stmts)
	}
	if got, want := collapseWhitespace(claimStatement), collapseWhitespace(tddClaimStatement(t)); got != want {
		t.Fatalf("claimStatement differs from TDD §3 (whitespace collapsed)\n got: %s\nwant: %s", got, want)
	}
}

var (
	errStatement   = errors.New("fake: statement failed")
	errNext        = errors.New("fake: rows failed")
	errBegin       = errors.New("fake: begin failed")
	errCommit      = errors.New("fake: commit failed")
	errRollback    = errors.New("fake: rollback failed")
	errNoHostName  = errors.New("fake: no host name")
	outcomeErrors  = []error{errStatement, errNext, errBegin, errCommit, errRollback}
	outcomeRowData = []driver.Value{"6f1c1a52-6a7f-4d3e-9a61-0a5f3b1c2d4e", []byte(`{"k":1}`), "0b7d5e2c-3f41-4a8b-b9c0-1d2e3f4a5b6c", int64(1), "5d0c3b9a-2e14-4f6a-8b7c-9d0e1f2a3b4c"}
)

// outcomeCase is one TestClaimTask_Outcomes case. A case with wantErrIs or wantText expects a failure.
type outcomeCase struct {
	name                       string
	setup                      func(c *claimFakeConnector)
	begins, commits, rollbacks int
	wantClaimed                bool
	wantErrIs                  []error
	wantText                   []string
	wantNotText                []string
	wantNoSentinel             bool
}

func TestClaimTask_Outcomes(t *testing.T) {
	claimedRow := outcomeRowData
	cases := []outcomeCase{
		{
			name: "claimed",
			setup: func(c *claimFakeConnector) {
				c.respond = func(int) claimResponse { return claimResponse{row: claimedRow} }
			},
			begins: 1, commits: 1, wantClaimed: true,
		},
		{name: "none", setup: func(*claimFakeConnector) {}, begins: 1, commits: 1},
		{
			name:   "begin error",
			setup:  func(c *claimFakeConnector) { c.beginErr = errBegin },
			begins: 1, wantErrIs: []error{errBegin}, wantText: []string{"worker: claim: begin:"},
		},
		{
			name: "statement error",
			setup: func(c *claimFakeConnector) {
				c.respond = func(int) claimResponse { return claimResponse{err: errStatement} }
			},
			begins: 1, rollbacks: 1, wantErrIs: []error{errStatement}, wantText: []string{"worker: claim: statement:"},
		},
		{
			name: "rows error at scan",
			setup: func(c *claimFakeConnector) {
				c.respond = func(int) claimResponse { return claimResponse{nextErr: errNext} }
			},
			begins: 1, rollbacks: 1, wantErrIs: []error{errNext}, wantText: []string{"worker: claim: statement:"},
		},
		{
			name: "scan conversion error",
			setup: func(c *claimFakeConnector) {
				c.respond = func(int) claimResponse {
					return claimResponse{row: []driver.Value{nil, []byte(`{}`), "0b7d5e2c-3f41-4a8b-b9c0-1d2e3f4a5b6c", int64(1), "5d0c3b9a-2e14-4f6a-8b7c-9d0e1f2a3b4c"}}
				}
			},
			begins: 1, rollbacks: 1, wantText: []string{"worker: claim: statement:"}, wantNoSentinel: true,
		},
		{
			name: "commit error",
			setup: func(c *claimFakeConnector) {
				c.respond = func(int) claimResponse { return claimResponse{row: claimedRow} }
				c.commitErr = errCommit
				c.rollbackErr = errRollback
			},
			begins: 1, commits: 1, wantErrIs: []error{errCommit},
			wantText: []string{"worker: claim: commit:"}, wantNotText: []string{"rollback:"},
		},
		{
			name: "rollback error",
			setup: func(c *claimFakeConnector) {
				c.respond = func(int) claimResponse { return claimResponse{err: errStatement} }
				c.rollbackErr = errRollback
			},
			begins: 1, rollbacks: 1, wantErrIs: []error{errStatement, errRollback},
			wantText: []string{"worker: claim: statement:", "worker: claim: rollback:"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			connector := newClaimFakeConnector()
			tc.setup(connector)
			task, claimed, err := claimTask(t.Context(), newClaimFakeDB(t, connector), testWorkerIdentity, 30)
			got := connector.counts()
			if got.begins != tc.begins || got.commits != tc.commits || got.rollbacks != tc.rollbacks {
				t.Errorf("begins/commits/rollbacks = %d/%d/%d, want %d/%d/%d",
					got.begins, got.commits, got.rollbacks, tc.begins, tc.commits, tc.rollbacks)
			}
			if tc.wantErrIs != nil || tc.wantText != nil {
				assertClaimFailure(t, tc, task, claimed, err)
				return
			}
			assertClaimSuccess(t, tc.wantClaimed, task, claimed, err)
		})
	}
}

// assertClaimSuccess checks a claimed or no-Task-available outcome against outcomeRowData.
func assertClaimSuccess(t *testing.T, wantClaimed bool, task claimedTask, claimed bool, err error) {
	t.Helper()
	if err != nil || claimed != wantClaimed {
		t.Fatalf("claimTask() = (_, %v, %v), want (_, %v, nil)", claimed, err, wantClaimed)
	}
	if !wantClaimed {
		if task.id != "" || task.payload != nil || task.leaseToken != "" {
			t.Errorf("task = %+v on no Task available, want the zero value", task)
		}
		return
	}
	want := outcomeRowData
	if task.id != want[0] || string(task.payload) != string(want[1].([]byte)) || task.leaseToken != want[2] { //nolint:forcetypeassert // fixed test data
		t.Errorf("task = {%q %q %q}, want the returned row", task.id, task.payload, task.leaseToken)
	}
	if int64(task.attemptCount) != want[3].(int64) || task.workflowID != want[4] { //nolint:forcetypeassert // fixed test data
		t.Errorf("task attempt count and Workflow = {%d %q}, want the returned row", task.attemptCount, task.workflowID)
	}
}

// assertClaimFailure checks a failure outcome: no Task, the expected causes and texts.
func assertClaimFailure(t *testing.T, tc outcomeCase, task claimedTask, claimed bool, err error) {
	t.Helper()
	if err == nil || claimed || task.id != "" || task.payload != nil || task.leaseToken != "" {
		t.Fatalf("claimTask() = (%+v, %v, %v), want (zero, false, error)", task, claimed, err)
	}
	for _, target := range tc.wantErrIs {
		if !errors.Is(err, target) {
			t.Errorf("errors.Is(%v, %v) = false", err, target)
		}
	}
	for _, s := range tc.wantText {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("error %q does not contain %q", err, s)
		}
	}
	for _, s := range tc.wantNotText {
		if strings.Contains(err.Error(), s) {
			t.Errorf("error %q contains %q", err, s)
		}
	}
	if tc.wantNoSentinel {
		for _, s := range outcomeErrors {
			if errors.Is(err, s) {
				t.Errorf("error %v matches unrelated sentinel %v", err, s)
			}
		}
	}
}

func TestClaimTask_ParametersAndFreshLeaseTokens(t *testing.T) {
	connector := newClaimFakeConnector()
	sqlDB := newClaimFakeDB(t, connector)
	const calls = 100
	for range calls {
		if _, _, err := claimTask(t.Context(), sqlDB, testWorkerIdentity, 30); err != nil {
			t.Fatalf("claimTask() error = %v", err)
		}
	}
	stmts := connector.recorded()
	if len(stmts) != calls {
		t.Fatalf("recorded %d statements, want %d", len(stmts), calls)
	}
	tokens := make(map[string]struct{}, calls)
	for i, s := range stmts {
		if len(s.args) != 3 {
			t.Fatalf("statement %d args = %v, want exactly [identity, token, ttl]", i, s.args)
		}
		identity, okID := s.args[0].(string)
		token, okToken := s.args[1].(string)
		ttl, okTTL := s.args[2].(int)
		if !okID || !okToken || !okTTL || identity != testWorkerIdentity || ttl != 30 {
			t.Fatalf("statement %d args = %#v, want [%q, <token>, 30] as (string, string, int)", i, s.args, testWorkerIdentity)
		}
		if !v4UUIDPattern.MatchString(token) {
			t.Fatalf("Lease token %q is not a lowercase v4 UUID", token)
		}
		tokens[token] = struct{}{}
	}
	if len(tokens) != calls {
		t.Errorf("%d distinct Lease tokens in %d claims, want %d", len(tokens), calls, calls)
	}

	t.Run("claimed token equals the bound token", func(t *testing.T) {
		echo := newClaimFakeConnector()
		var bound string
		echo.respond = func(int) claimResponse {
			stmts := echo.recorded()
			bound, _ = stmts[len(stmts)-1].args[1].(string)
			return claimResponse{row: []driver.Value{"6f1c1a52-6a7f-4d3e-9a61-0a5f3b1c2d4e", []byte(`{}`), bound, int64(1), "5d0c3b9a-2e14-4f6a-8b7c-9d0e1f2a3b4c"}}
		}
		task, claimed, err := claimTask(t.Context(), newClaimFakeDB(t, echo), testWorkerIdentity, 30)
		if err != nil || !claimed {
			t.Fatalf("claimTask() = (_, %v, %v), want claimed", claimed, err)
		}
		if task.leaseToken != bound {
			t.Errorf("returned Lease token %q, want the bound $2 %q", task.leaseToken, bound)
		}
	})
}

func TestClaimTask_ContextAlreadyDone(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Hour))
	t.Cleanup(cancel)
	contexts := map[string]context.Context{"cancelled": cancelledContext(), "deadline in the past": expired}
	wants := map[string]error{"cancelled": context.Canceled, "deadline in the past": context.DeadlineExceeded}
	for name, ctx := range contexts {
		tc := struct{ want error }{wants[name]}
		t.Run(name, func(t *testing.T) {
			connector := newClaimFakeConnector()
			task, claimed, err := claimTask(ctx, newClaimFakeDB(t, connector), testWorkerIdentity, 30)
			if !errors.Is(err, tc.want) || claimed || task.id != "" {
				t.Fatalf("claimTask() = (%+v, %v, %v), want failure matching %v", task, claimed, err, tc.want)
			}
			if c := connector.counts(); c.connects != 0 || c.begins != 0 {
				t.Errorf("connects/begins = %d/%d, want 0/0", c.connects, c.begins)
			}
		})
	}
}

func TestClaimTask_ContextCancelledMidClaim(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	connector := newClaimFakeConnector()
	connector.respond = func(int) claimResponse {
		return claimResponse{hook: func(context.Context) { cancel() }}
	}
	_, claimed, err := claimTask(ctx, newClaimFakeDB(t, connector), testWorkerIdentity, 30)
	if !errors.Is(err, context.Canceled) || claimed {
		t.Fatalf("claimTask() = (_, %v, %v), want failure matching context.Canceled", claimed, err)
	}
	if !strings.Contains(err.Error(), "worker: claim: statement:") {
		t.Errorf("error %q does not contain %q", err, "worker: claim: statement:")
	}
	if c := connector.counts(); c.commits != 0 {
		t.Errorf("commits = %d, want 0", c.commits)
	}
}

func TestClaimTask_RejectsInvalidInput(t *testing.T) {
	connector := newClaimFakeConnector()
	sqlDB := newClaimFakeDB(t, connector)
	cases := []struct {
		name     string
		ds       claimDatastore
		identity string
		ttl      int
		want     string
	}{
		{"nil handle", nil, testWorkerIdentity, 30, "Datastore handle is nil"},
		{"empty identity", sqlDB, "", 30, "Worker identity is empty"},
		{"whitespace identity", sqlDB, " \t", 30, "Worker identity is empty"},
		{"256-rune identity", sqlDB, strings.Repeat("é", 256), 30, "Worker identity exceeds 255 characters (got 256)"},
		{"TTL zero", sqlDB, testWorkerIdentity, 0, "Lease TTL must be greater than 0 (got 0)"},
		{"TTL negative", sqlDB, testWorkerIdentity, -1, "Lease TTL must be greater than 0 (got -1)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, claimed, err := claimTask(t.Context(), tc.ds, tc.identity, tc.ttl)
			if !errors.Is(err, errInvalidClaimInput) || claimed {
				t.Fatalf("claimTask() = (_, %v, %v), want errInvalidClaimInput", claimed, err)
			}
			if want := "worker: invalid claim input: " + tc.want; err.Error() != want {
				t.Errorf("error %q, want %q", err, want)
			}
		})
	}
	if c := connector.counts(); c.connects != 0 {
		t.Fatalf("connects = %d after invalid inputs, want 0", c.connects)
	}

	t.Run("255-rune identity accepted", func(t *testing.T) {
		if _, _, err := claimTask(t.Context(), sqlDB, strings.Repeat("é", 255), 30); err != nil {
			t.Fatalf("claimTask() error = %v, want nil", err)
		}
		if c := connector.counts(); c.begins != 1 {
			t.Errorf("begins = %d, want 1", c.begins)
		}
	})
}

func TestNewWorkerIdentity(t *testing.T) {
	host := func(name string, err error) func() (string, error) {
		return func() (string, error) { return name, err }
	}
	longHost := strings.Repeat("é", 300)
	cases := []struct {
		name       string
		hostname   func() (string, error)
		wantPrefix string // "" means the suffix alone
	}{
		{"host name", host("host-a", nil), "host-a"},
		{"trimmed host name", host(" host-b ", nil), "host-b"},
		{"host name error", host("host-c", errNoHostName), ""},
		{"empty host name", host("", nil), ""},
		{"whitespace host name", host("  ", nil), ""},
		{"invalid UTF-8 host name", host("\xff", nil), ""},
		{"over-long host name", host(longHost, nil), strings.Repeat("é", maxWorkerIdentityLength-1-26)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := newWorkerIdentity(tc.hostname)
			if utf8.RuneCountInString(id) > maxWorkerIdentityLength {
				t.Fatalf("identity has %d runes, want at most %d", utf8.RuneCountInString(id), maxWorkerIdentityLength)
			}
			suffix := id
			if tc.wantPrefix != "" {
				var ok bool
				suffix, ok = strings.CutPrefix(id, tc.wantPrefix+"-")
				if !ok {
					t.Fatalf("identity %q, want prefix %q", id, tc.wantPrefix+"-")
				}
			}
			if !identitySuffixPattern.MatchString(suffix) {
				t.Fatalf("identity suffix %q, want 26 base32 characters", suffix)
			}
			if tc.name == "over-long host name" && utf8.RuneCountInString(id) != maxWorkerIdentityLength {
				t.Errorf("identity has %d runes, want exactly %d", utf8.RuneCountInString(id), maxWorkerIdentityLength)
			}
			if again := newWorkerIdentity(tc.hostname); again == id {
				t.Errorf("two calls returned the same identity %q", id)
			}
		})
	}
}
