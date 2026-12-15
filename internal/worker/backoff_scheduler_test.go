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
// TC-117: the Backoff Scan statement, its count, FR-005a and error wrapping.
// ---------------------------------------------------------------------------

// specBackoffResumptionStatement is FR-002's statement exactly as spec.md prints it.
const specBackoffResumptionStatement = `
WITH backoff_ready AS (
    SELECT id FROM tasks
    WHERE state = 'Eligible'
      AND next_eligible_at <= NOW()
      AND next_eligible_at IS NOT NULL
    FOR UPDATE SKIP LOCKED
)
SELECT pg_notify('task_eligible', id::text) FROM backoff_ready
`

var (
	errScanTest       = errors.New("test: scan failure")
	errScanTestDriver = errors.New("test: driver failure")
)

// scanFake returns a scan fake and a pool on it that answers every scan with respond.
func scanFake(t *testing.T, respond func(call int) scanResponse) (*scanFakeConnector, backoffScanDatastore) {
	t.Helper()
	c := newScanFakeConnector()
	c.respond = respond
	return c, newScanFakeDB(t, c)
}

func TestBackoffScan_StatementMatchesSpec(t *testing.T) {
	if got, want := collapseWhitespace(backoffResumptionStatement), collapseWhitespace(specBackoffResumptionStatement); got != want {
		t.Fatalf("backoffResumptionStatement =\n%s\nwant FR-002's\n%s", got, want)
	}
	c, ds := scanFake(t, nil)
	if _, err := scanBackoffResumption(t.Context(), ds); err != nil {
		t.Fatalf("scanBackoffResumption: %v", err)
	}
	stmts := c.recorded()
	if len(stmts) != 1 {
		t.Fatalf("recorded %d statements, want 1", len(stmts))
	}
	if stmts[0].query != backoffResumptionStatement {
		t.Errorf("statement = %q, want backoffResumptionStatement", stmts[0].query)
	}
	if len(stmts[0].args) != 0 {
		t.Errorf("statement args = %v, want none", stmts[0].args)
	}
}

func TestBackoffScan_ReportsNotifiedCount(t *testing.T) {
	for _, rows := range []int64{0, 1, 3} {
		t.Run(strconv.FormatInt(rows, 10), func(t *testing.T) {
			_, ds := scanFake(t, func(int) scanResponse { return scanResponse{rows: rows} })
			notified, err := scanBackoffResumption(t.Context(), ds)
			if err != nil || notified != rows {
				t.Fatalf("scanBackoffResumption = (%d, %v), want (%d, nil)", notified, err, rows)
			}
		})
	}
}

// scanEnders end a scan's context from inside the fake driver, with no wall-clock wait: cancel
// cancels the scan's parent, expire expires its bound (fakeRenewalBounds).
type scanEnders struct {
	cancel context.CancelFunc
	expire func()
}

func TestBackoffScan_WrapsErrors(t *testing.T) {
	cases := []struct {
		name   string
		resp   func(end scanEnders) scanResponse
		prefix string
		is     []error
	}{
		{
			name:   "statement error",
			resp:   func(scanEnders) scanResponse { return scanResponse{err: errScanTest} },
			prefix: "worker: backoff scan: statement: ",
			is:     []error{errScanTest},
		},
		{
			name:   "rows-affected error",
			resp:   func(scanEnders) scanResponse { return scanResponse{rowsAffectedErr: errScanTest} },
			prefix: "worker: backoff scan: rows affected: ",
			is:     []error{errScanTest},
		},
		{
			name: "context ended during the statement",
			resp: func(end scanEnders) scanResponse {
				return scanResponse{hook: func(context.Context) { end.cancel() }, err: errScanTestDriver}
			},
			prefix: "worker: backoff scan: statement: ",
			is:     []error{context.Canceled, errScanTestDriver},
		},
		{
			name: "bound expired during the statement",
			resp: func(end scanEnders) scanResponse {
				return scanResponse{hook: func(context.Context) { end.expire() }, err: errScanTestDriver}
			},
			prefix: "worker: backoff scan: statement: ",
			is:     []error{context.DeadlineExceeded, errScanTestDriver},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			bounds := newFakeRenewalBounds()
			ctx, release := bounds.withBound(parent, backoffScanBound)
			defer release()
			end := scanEnders{cancel: cancel, expire: func() { bounds.expire(0) }}
			_, ds := scanFake(t, func(int) scanResponse { return tc.resp(end) })
			notified, err := scanBackoffResumption(ctx, ds)
			if err == nil {
				t.Fatal("scanBackoffResumption returned no error")
			}
			if notified != 0 {
				t.Errorf("notified = %d on error, want 0", notified)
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

func TestBackoffScan_RejectsInvalidInput(t *testing.T) {
	t.Run("nil handle", func(t *testing.T) {
		notified, err := scanBackoffResumption(t.Context(), nil)
		if !errors.Is(err, errInvalidBackoffScanInput) || notified != 0 {
			t.Fatalf("scanBackoffResumption(nil) = (%d, %v), want errInvalidBackoffScanInput", notified, err)
		}
		if !strings.HasPrefix(err.Error(), "worker: backoff scan") || !strings.Contains(err.Error(), "Datastore handle is nil") {
			t.Errorf("error %q lacks the call-site context", err)
		}
	})
	t.Run("nil handle and ended context", func(t *testing.T) {
		_, err := scanBackoffResumption(cancelledContext(), nil)
		if !errors.Is(err, errInvalidBackoffScanInput) || errors.Is(err, context.Canceled) {
			t.Fatalf("error %v, want errInvalidBackoffScanInput and not context.Canceled", err)
		}
	})
}

func TestBackoffScan_ContextAlreadyDone(t *testing.T) {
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
			c, ds := scanFake(t, nil)
			notified, err := scanBackoffResumption(ctx, ds)
			if !errors.Is(err, tc.want) || notified != 0 {
				t.Fatalf("scanBackoffResumption = (%d, %v), want %v", notified, err, tc.want)
			}
			if !strings.HasPrefix(err.Error(), "worker: backoff scan: ") {
				t.Errorf("error %q lacks the call-site context", err)
			}
			if n, stmts := c.connections(), c.recorded(); n != 0 || len(stmts) != 0 {
				t.Errorf("connections = %d, statements = %d, want none", n, len(stmts))
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TC-120 (part 1): FR-012 classification and logging rules.
// ---------------------------------------------------------------------------

func TestClassifyBackoffScan_Partition(t *testing.T) {
	deadline, cancelDeadline := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelDeadline()
	contexts := []struct {
		name  string
		ctx   func() context.Context
		ended bool
	}{
		{"live", context.Background, false},
		{"cancelled", cancelledContext, true},
		{"deadline-exceeded", func() context.Context { return deadline }, true},
	}
	errs := []struct {
		name string
		err  error
	}{
		{"nil", nil},
		{"plain", errScanTest},
		{"canceled", fmt.Errorf("worker: backoff scan: statement: %w", context.Canceled)},
		{"deadline", fmt.Errorf("worker: backoff scan: statement: %w", context.DeadlineExceeded)},
		{"invalid input", fmt.Errorf("%w: Datastore handle is nil", errInvalidBackoffScanInput)},
	}
	for _, c := range contexts {
		for _, e := range errs {
			t.Run(c.name+"/"+e.name, func(t *testing.T) {
				want := backoffScanSucceeded
				switch {
				case c.ended:
					want = backoffScanStopped
				case e.err != nil:
					want = backoffScanFailed
				}
				got := classifyBackoffScan(c.ctx(), e.err)
				if got != want {
					t.Errorf("classifyBackoffScan = %d, want %d", got, want)
				}
				matches := 0
				for _, class := range []backoffScanClass{backoffScanStopped, backoffScanFailed, backoffScanSucceeded} {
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
}

// wantEntry is one expected log entry: level, message and attributes in order.
type wantEntry struct {
	level slog.Level
	msg   string
	attrs []slog.Attr
}

// requireEntries fails unless got equals want entry for entry, attributes in order.
func requireEntries(t *testing.T, got []recordedEntry, want []wantEntry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("recorded %d entries %v, want %d %v", len(got), describeEntries(got), len(want), want)
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.level != w.level || g.msg != w.msg || len(g.ordered) != len(w.attrs) {
			t.Fatalf("entry %d = %v, want %v", i, describeEntries(got[i:i+1]), w)
		}
		for j, a := range w.attrs {
			if !g.ordered[j].Equal(a) {
				t.Fatalf("entry %d attribute %d = %v, want %v", i, j, g.ordered[j], a)
			}
		}
	}
}

func describeEntries(entries []recordedEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, fmt.Sprintf("%s %q %v", e.level, e.msg, e.ordered))
	}
	return out
}

func scanFailedWarn(d *Daemon, err error) wantEntry {
	return wantEntry{slog.LevelWarn, "worker backoff scan failed", []slog.Attr{slog.String("error", d.redactError(err))}}
}

func scanFailedDebug(d *Daemon, err error, n int) wantEntry {
	return wantEntry{
		slog.LevelDebug, "worker backoff scan failed",
		[]slog.Attr{slog.String("error", d.redactError(err)), slog.Int("consecutive_failures", n)},
	}
}

func scanRecovered(f int) wantEntry {
	return wantEntry{slog.LevelInfo, "worker backoff scan recovered", []slog.Attr{slog.Int("consecutive_failures", f)}}
}

func scanNotified(k int64) wantEntry {
	return wantEntry{slog.LevelDebug, "worker backoff scan", []slog.Attr{slog.Int64("notified", k)}}
}

func TestLogBackoffScan_Rules(t *testing.T) {
	pools, _, _ := testPools(t)
	timeoutErr := fmt.Errorf("worker: backoff scan: statement: %w", context.DeadlineExceeded)
	type call struct {
		stopped  bool
		failures int
		notified int64
		err      error
	}
	const live, stopped = false, true
	type ruleCase struct {
		name  string
		call  call
		after int
		want  func(d *Daemon) []wantEntry
	}
	cases := make([]ruleCase, 0, 15)
	cases = append(cases, []ruleCase{
		{"AS1 k=1", call{live, 0, 1, nil}, 0, func(*Daemon) []wantEntry { return []wantEntry{scanNotified(1)} }},
		{"AS1 k=3", call{live, 0, 3, nil}, 0, func(*Daemon) []wantEntry { return []wantEntry{scanNotified(3)} }},
		{"AS2 k=0", call{live, 0, 0, nil}, 0, func(*Daemon) []wantEntry { return nil }},
		{"AS3 first failure", call{live, 0, 0, errScanTest}, 1, func(d *Daemon) []wantEntry {
			return []wantEntry{scanFailedWarn(d, errScanTest)}
		}},
		{"AS3 second failure", call{live, 1, 0, errScanTest}, 2, func(d *Daemon) []wantEntry {
			return []wantEntry{scanFailedDebug(d, errScanTest, 2)}
		}},
		{"AS3 third failure", call{live, 2, 0, errScanTest}, 3, func(d *Daemon) []wantEntry {
			return []wantEntry{scanFailedDebug(d, errScanTest, 3)}
		}},
		{"AS3 bound timeout is a failure", call{live, 0, 0, timeoutErr}, 1, func(d *Daemon) []wantEntry {
			return []wantEntry{scanFailedWarn(d, timeoutErr)}
		}},
		{"AS4 recovery k=0", call{live, 3, 0, nil}, 0, func(*Daemon) []wantEntry { return []wantEntry{scanRecovered(3)} }},
		{"AS5 recovery precedes count", call{live, 2, 2, nil}, 0, func(*Daemon) []wantEntry {
			return []wantEntry{scanRecovered(2), scanNotified(2)}
		}},
	}...)
	for _, f := range []int{0, 2} {
		for _, c := range []struct {
			name     string
			notified int64
			err      error
		}{{"error", 0, errScanTest}, {"k=0", 0, nil}, {"k=2", 2, nil}} {
			cases = append(cases, ruleCase{
				fmt.Sprintf("AS6 stopped %s f=%d", c.name, f),
				call{stopped, f, c.notified, c.err},
				f,
				func(*Daemon) []wantEntry { return nil },
			})
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			td := newTestDaemon(t, pools)
			ctx := context.Background()
			if tc.call.stopped {
				ctx = cancelledContext()
			}
			got := td.d.logBackoffScan(ctx, tc.call.failures, tc.call.notified, tc.call.err)
			if got != tc.after {
				t.Errorf("logBackoffScan returned %d, want %d", got, tc.after)
			}
			requireEntries(t, td.logs.snapshot(), tc.want(td.d))
		})
	}

	t.Run("redacts credentials", func(t *testing.T) {
		const password = "s19-scan-secret-pw"
		url := "postgres://cronos:" + password + "@db.invalid:5432/cronos"
		td := newUninitTestDaemon(t)
		cfg := validConfig()
		cfg.DatabaseURL = url
		if err := td.d.Init(cfg, pools, td.logger, noopTracer()); err != nil {
			t.Fatalf("Init: %v", err)
		}
		leaky := fmt.Errorf("worker: backoff scan: statement: dial %s: password %s rejected: %w", url, password, errScanTest)
		failures := td.d.logBackoffScan(t.Context(), 0, 0, leaky)
		td.d.logBackoffScan(t.Context(), failures, 0, leaky)
		for _, e := range td.logs.snapshot() {
			for _, a := range e.ordered {
				if strings.Contains(a.Value.String(), password) {
					t.Errorf("entry %q attribute %s reveals the password", e.msg, a)
				}
			}
		}
	})
}
