package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// TC-123: the Expiry Enforcement statement, the reaped count, FR-006 and error wrapping.
// TC-127 (part 1): FR-013 pass classification and logging rules.
// ---------------------------------------------------------------------------

// specExpiryEnforcementStatement is 020/FR-002's statement exactly as spec.md prints it.
const specExpiryEnforcementStatement = `
WITH expired_tasks AS (
    SELECT id FROM tasks
    WHERE state = 'Claimed' AND expires_at < NOW()
    ORDER BY expires_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1000
),
reaped_tasks AS (
    UPDATE tasks
    SET state = 'Eligible',
        lease_token = NULL,
        worker_id = NULL
    WHERE id IN (SELECT id FROM expired_tasks)
    RETURNING id
)
SELECT pg_notify('task_eligible', id::text) FROM reaped_tasks
`

var (
	errReapTest       = errors.New("test: reap failure")
	errReapTestDriver = errors.New("test: reap driver failure")
)

// reapFake returns a reap fake and a pool on it that answers every step with respond.
func reapFake(t *testing.T, respond func(call int) reapResponse) (*reapFakeConnector, reapDatastore) {
	t.Helper()
	c := newReapFakeConnector(respond)
	return c, newReapFakeDB(t, c)
}

func TestReapStep_StatementMatchesSpec(t *testing.T) {
	collapsed := collapseWhitespace(expiryEnforcementStatement)
	if want := collapseWhitespace(specExpiryEnforcementStatement); collapsed != want {
		t.Fatalf("expiryEnforcementStatement =\n%s\nwant FR-002's\n%s", collapsed, want)
	}
	if want := "LIMIT " + strconv.Itoa(reapStepLimit) + " "; !strings.Contains(collapsed, want) {
		t.Errorf("statement does not contain %q: its LIMIT and reapStepLimit (%d) differ", want, reapStepLimit)
	}
	c, ds := reapFake(t, nil)
	if _, err := reapExpiredLeases(t.Context(), ds); err != nil {
		t.Fatalf("reapExpiredLeases: %v", err)
	}
	stmts := c.recorded()
	if len(stmts) != 1 {
		t.Fatalf("recorded %d statements, want 1", len(stmts))
	}
	if stmts[0].query != expiryEnforcementStatement {
		t.Errorf("statement = %q, want expiryEnforcementStatement", stmts[0].query)
	}
	if len(stmts[0].args) != 0 {
		t.Errorf("statement args = %v, want none", stmts[0].args)
	}
}

func TestReapStep_ReportsReapedCount(t *testing.T) {
	for _, rows := range []int64{0, 1, reapStepLimit} {
		t.Run(strconv.FormatInt(rows, 10), func(t *testing.T) {
			_, ds := reapFake(t, func(int) reapResponse { return reapResponse{rows: rows} })
			reaped, err := reapExpiredLeases(t.Context(), ds)
			if err != nil || reaped != rows {
				t.Fatalf("reapExpiredLeases = (%d, %v), want (%d, nil)", reaped, err, rows)
			}
		})
	}
}

func TestReapStep_WrapsErrors(t *testing.T) {
	type enders struct {
		cancel context.CancelFunc
		expire func()
	}
	cases := []struct {
		name   string
		resp   func(end enders) reapResponse
		prefix string
		is     []error
	}{
		{
			name:   "statement error",
			resp:   func(enders) reapResponse { return reapResponse{err: errReapTestDriver} },
			prefix: "worker: reap step: statement: ",
			is:     []error{errReapTestDriver},
		},
		{
			name:   "rows-affected error",
			resp:   func(enders) reapResponse { return reapResponse{rowsAffectedErr: errReapTestDriver} },
			prefix: "worker: reap step: rows affected: ",
			is:     []error{errReapTestDriver},
		},
		{
			name: "context cancelled during the statement",
			resp: func(end enders) reapResponse {
				return reapResponse{hook: func(context.Context) { end.cancel() }, err: errReapTestDriver}
			},
			prefix: "worker: reap step: statement: ",
			is:     []error{context.Canceled, errReapTestDriver},
		},
		{
			name: "bound expired during the statement",
			resp: func(end enders) reapResponse {
				return reapResponse{hook: func(context.Context) { end.expire() }, err: errReapTestDriver}
			},
			prefix: "worker: reap step: statement: ",
			is:     []error{context.DeadlineExceeded, errReapTestDriver},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			bounds := newFakeRenewalBounds()
			ctx, release := bounds.withBound(parent, reapStepBound)
			defer release()
			end := enders{cancel: cancel, expire: func() { bounds.expire(0) }}
			_, ds := reapFake(t, func(int) reapResponse { return tc.resp(end) })
			reaped, err := reapExpiredLeases(ctx, ds)
			if err == nil {
				t.Fatal("reapExpiredLeases returned no error")
			}
			if reaped != 0 {
				t.Errorf("reaped = %d on error, want 0", reaped)
			}
			if !strings.HasPrefix(err.Error(), tc.prefix) {
				t.Errorf("error %q, want prefix %q", err, tc.prefix)
			}
			for _, target := range tc.is {
				if !errors.Is(err, target) {
					t.Errorf("error %q does not match %v", err, target)
				}
			}
		})
	}
}

func TestReapStep_RejectsInvalidInput(t *testing.T) {
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	for _, tc := range []struct {
		name   string
		ctx    func() context.Context
		notErr error
	}{
		{"live context", context.Background, nil},
		{"cancelled context", cancelledContext, context.Canceled},
		{"expired context", func() context.Context { return expired }, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reaped, err := reapExpiredLeases(tc.ctx(), nil)
			if !errors.Is(err, errInvalidReapInput) || reaped != 0 {
				t.Fatalf("reapExpiredLeases(nil) = (%d, %v), want errInvalidReapInput", reaped, err)
			}
			if tc.notErr != nil && errors.Is(err, tc.notErr) {
				t.Errorf("error %v matches %v; the nil handle must be rejected before the context check", err, tc.notErr)
			}
			if want := "worker: reap step: invalid input: Datastore handle is nil"; err.Error() != want {
				t.Errorf("error %q, want %q", err, want)
			}
		})
	}
}

func TestReapStep_ContextAlreadyDone(t *testing.T) {
	cases := []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{"cancelled", func() (context.Context, context.CancelFunc) { return cancelledContext(), func() {} }, context.Canceled},
		{"expired", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}, context.DeadlineExceeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := tc.ctx()
			defer cancel()
			c, ds := reapFake(t, nil)
			reaped, err := reapExpiredLeases(ctx, ds)
			if !errors.Is(err, tc.want) || reaped != 0 {
				t.Fatalf("reapExpiredLeases = (%d, %v), want %v", reaped, err, tc.want)
			}
			if !strings.HasPrefix(err.Error(), "worker: reap step: ") {
				t.Errorf("error %q lacks the call-site context", err)
			}
			if n, stmts := c.connections(), c.recorded(); n != 0 || len(stmts) != 0 {
				t.Errorf("connections = %d, statements = %d, want none", n, len(stmts))
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TC-127 (part 1)
// ---------------------------------------------------------------------------

func TestClassifyReapPass_Partition(t *testing.T) {
	for _, tc := range []struct {
		stopped bool
		err     error
		want    reapPassClass
	}{
		{true, nil, reapPassStopped},
		{true, errReapTest, reapPassStopped},
		{false, errReapTest, reapPassFailed},
		{false, nil, reapPassSucceeded},
	} {
		t.Run(fmt.Sprintf("stopped=%v/err=%v", tc.stopped, tc.err), func(t *testing.T) {
			got := classifyReapPass(tc.stopped, tc.err)
			if got != tc.want {
				t.Errorf("classifyReapPass = %d, want %d", got, tc.want)
			}
			matches := 0
			for _, class := range []reapPassClass{reapPassStopped, reapPassFailed, reapPassSucceeded} {
				if got == class {
					matches++
				}
			}
			if matches != 1 {
				t.Errorf("class %d matches %d of the three classes, want exactly 1", got, matches)
			}
		})
	}
}

// Expected reaper entries, attributes in contract §4 order.

func reapPassEntry(k int64) wantEntry {
	return wantEntry{slog.LevelInfo, "worker reap pass", []slog.Attr{slog.Int64("reaped", k)}}
}

func reapRecovered(f int) wantEntry {
	return wantEntry{slog.LevelInfo, "worker reap pass recovered", []slog.Attr{slog.Int("consecutive_failures", f)}}
}

func reapFailedWarn(d *Daemon, err error, k int64) wantEntry {
	attrs := []slog.Attr{slog.String("error", d.redactError(err))}
	if k >= 1 {
		attrs = append(attrs, slog.Int64("reaped", k))
	}
	return wantEntry{slog.LevelWarn, "worker reap pass failed", attrs}
}

func reapFailedDebug(d *Daemon, err error, n int, k int64) wantEntry {
	attrs := []slog.Attr{slog.String("error", d.redactError(err)), slog.Int("consecutive_failures", n)}
	if k >= 1 {
		attrs = append(attrs, slog.Int64("reaped", k))
	}
	return wantEntry{slog.LevelDebug, "worker reap pass failed", attrs}
}

func TestLogReapPass_Rules(t *testing.T) {
	pools, _, _ := testPools(t)
	type call struct {
		stopped  bool
		failures int
		reaped   int64
		err      error
	}
	const live, stopped = false, true
	type ruleCase struct {
		name  string
		call  call
		after int
		want  func(d *Daemon) []wantEntry
	}
	cases := make([]ruleCase, 0, 16)
	cases = append(cases, []ruleCase{
		{"AS1 idle k=0 f=0", call{live, 0, 0, nil}, 0, func(*Daemon) []wantEntry { return nil }},
		{"AS1 k=1", call{live, 0, 1, nil}, 0, func(*Daemon) []wantEntry { return []wantEntry{reapPassEntry(1)} }},
		{"AS5 recovery k=0", call{live, 3, 0, nil}, 0, func(*Daemon) []wantEntry { return []wantEntry{reapRecovered(3)} }},
		{"AS5 recovery precedes count", call{live, 2, 5, nil}, 0, func(*Daemon) []wantEntry {
			return []wantEntry{reapRecovered(2), reapPassEntry(5)}
		}},
		{"AS3 first failure", call{live, 0, 0, errReapTest}, 1, func(d *Daemon) []wantEntry {
			return []wantEntry{reapFailedWarn(d, errReapTest, 0)}
		}},
		{"AS4 first failure after a full step", call{live, 0, 1000, errReapTest}, 1, func(d *Daemon) []wantEntry {
			return []wantEntry{reapFailedWarn(d, errReapTest, 1000)}
		}},
		{"AS3 second failure", call{live, 1, 0, errReapTest}, 2, func(d *Daemon) []wantEntry {
			return []wantEntry{reapFailedDebug(d, errReapTest, 2, 0)}
		}},
		{"AS4 later failure with k", call{live, 4, 3, errReapTest}, 5, func(d *Daemon) []wantEntry {
			return []wantEntry{reapFailedDebug(d, errReapTest, 5, 3)}
		}},
	}...)
	for _, f := range []int{0, 3} {
		for _, c := range []struct {
			name   string
			reaped int64
			err    error
		}{{"nil error", 0, nil}, {"error", 0, errReapTest}, {"k=1000", 1000, nil}, {"k=1000 error", 1000, errReapTest}} {
			cases = append(cases, ruleCase{
				fmt.Sprintf("AS6 stopped %s f=%d", c.name, f),
				call{stopped, f, c.reaped, c.err},
				f,
				func(*Daemon) []wantEntry { return nil },
			})
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			td := newTestDaemon(t, pools)
			got := td.d.logReapPass(t.Context(), tc.call.failures, tc.call.stopped, tc.call.reaped, tc.call.err)
			if got != tc.after {
				t.Errorf("logReapPass returned %d, want %d", got, tc.after)
			}
			requireEntries(t, td.logs.snapshot(), tc.want(td.d))
		})
	}
}
