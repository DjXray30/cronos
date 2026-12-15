package worker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// Narrow renewal fake (016 research R-09): a database/sql driver that answers only
// renewalStatement through ExecContext, with a per-call response function. It counts connections
// and transaction attempts and never returns driver.ErrBadConn, so database/sql never retries and
// the counts stay exact.
// ---------------------------------------------------------------------------

var errRenewalFakeMisuse = errors.New("renewal fake: misuse")

// renewalResponse is the fake's answer to one renewal. hook runs first, outside the fake's mutex;
// then err, then the context error once ctx is done, then the result.
type renewalResponse struct {
	rowsAffected    int64
	err             error
	rowsAffectedErr error
	hook            func(ctx context.Context)
}

// commitResponse is the fake's answer to one commit statement, mirroring renewalResponse: hook
// runs first with the statement's ctx, then err, then the result.
type commitResponse struct {
	rowsAffected    int64
	err             error
	rowsAffectedErr error
	hook            func(ctx context.Context)
}

// renewalFakeConnector is a driver.Connector whose connections answer renewalStatement and the
// four commit statements, and whose transactions count begins, commits and rollbacks.
type renewalFakeConnector struct {
	mu         sync.Mutex
	connects   int
	begins     int
	commits    int
	rollbacks  int
	statements []recordedStatement
	// respond answers renewal n (1-based, counted across renewalStatement executions only, so
	// commit statements never shift it). Nil means one row affected.
	respond func(call int) renewalResponse
	// renewalCalls counts renewalStatement executions; it numbers respond's calls.
	renewalCalls int
	// commitRespond answers commit statement n (1-based, counted across all commit statements).
	// Nil means one row affected.
	commitRespond func(call int, query string) commitResponse
	// commitCalls counts commit statement executions; it numbers commitRespond's calls.
	commitCalls int
	// beginErr, commitErr and rollbackErr make BeginTx, Commit and Rollback fail.
	beginErr, commitErr, rollbackErr error
	// beginHook, if set before use, sees each BeginTx context (under the fake's mutex).
	beginHook func(ctx context.Context)
	// changed is notified after every recorded statement, so tests can wait without sleeping.
	changed *broadcast
}

func newRenewalFakeConnector() *renewalFakeConnector {
	return &renewalFakeConnector{changed: newBroadcast()}
}

type renewalFakeCounts struct{ connects, begins, commits, rollbacks int }

func (c *renewalFakeConnector) counts() renewalFakeCounts {
	c.mu.Lock()
	defer c.mu.Unlock()
	return renewalFakeCounts{connects: c.connects, begins: c.begins, commits: c.commits, rollbacks: c.rollbacks}
}

func (c *renewalFakeConnector) recorded() []recordedStatement {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]recordedStatement(nil), c.statements...)
}

// countStatement returns how many recorded statements are query.
func (c *renewalFakeConnector) countStatement(query string) int {
	n := 0
	for _, s := range c.recorded() {
		if s.query == query {
			n++
		}
	}
	return n
}

// setRespond replaces the response function; safe while a heartbeat is running.
func (c *renewalFakeConnector) setRespond(respond func(call int) renewalResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.respond = respond
}

// setCommitRespond replaces the commit response function; safe while a Daemon is running.
func (c *renewalFakeConnector) setCommitRespond(respond func(call int, query string) commitResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.commitRespond = respond
}

// waitForStatements blocks until at least n statements are recorded.
func (c *renewalFakeConnector) waitForStatements(t *testing.T, n int) {
	t.Helper()
	c.changed.waitUntil(t, func() bool { return len(c.recorded()) >= n })
}

func (c *renewalFakeConnector) Connect(context.Context) (driver.Conn, error) {
	c.mu.Lock()
	c.connects++
	c.mu.Unlock()
	return &renewalFakeConn{c: c}, nil
}

func (*renewalFakeConnector) Driver() driver.Driver { return renewalFakeDriver{} }

type renewalFakeDriver struct{}

func (renewalFakeDriver) Open(string) (driver.Conn, error) { return nil, errRenewalFakeMisuse }

type renewalFakeConn struct{ c *renewalFakeConnector }

func (*renewalFakeConn) Prepare(string) (driver.Stmt, error) { return nil, errRenewalFakeMisuse }
func (*renewalFakeConn) Close() error                        { return nil }
func (*renewalFakeConn) Begin() (driver.Tx, error)           { return nil, errRenewalFakeMisuse }

// CheckNamedValue accepts every argument unchanged, as pgx does, so recorded values keep their Go
// types (the TTL stays an int).
func (*renewalFakeConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (f *renewalFakeConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	if f.c.beginHook != nil {
		f.c.beginHook(ctx)
	}
	f.c.begins++
	if f.c.beginErr != nil {
		return nil, f.c.beginErr
	}
	return renewalFakeTx{c: f.c}, nil
}

// renewalFakeTx counts commits and rollbacks; statements inside it reach ExecContext through
// database/sql, so the recording order shows the whole sequence.
type renewalFakeTx struct{ c *renewalFakeConnector }

func (tx renewalFakeTx) Commit() error {
	tx.c.mu.Lock()
	defer tx.c.mu.Unlock()
	tx.c.commits++
	return tx.c.commitErr
}

func (tx renewalFakeTx) Rollback() error {
	tx.c.mu.Lock()
	defer tx.c.mu.Unlock()
	tx.c.rollbacks++
	return tx.c.rollbackErr
}

// isCommitStatement reports whether query is one of the four commit statements, one of the three
// DAG evaluation statements the success transaction runs, or one of the two further failure
// evaluation statements the terminal transaction runs.
func isCommitStatement(query string) bool {
	switch query {
	case successCommitStatement, retryCommitStatement, notifyEligibleStatement, terminalCommitStatement,
		workflowLockStatement, eligibilityStatement, workflowCompletionStatement,
		failureCascadeStatement, workflowFailureStatement:
		return true
	default:
		return false
	}
}

func (*renewalFakeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return nil, errRenewalFakeMisuse
}

func (f *renewalFakeConn) ExecContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Result, error) {
	c := f.c
	args := make([]driver.Value, len(named))
	for i, nv := range named {
		args[i] = nv.Value
	}
	c.mu.Lock()
	c.statements = append(c.statements, recordedStatement{query: query, args: args})
	respond, commitRespond := c.respond, c.commitRespond
	var renewalCall, commitCall int
	switch {
	case isCommitStatement(query):
		c.commitCalls++
		commitCall = c.commitCalls
	case query == renewalStatement:
		c.renewalCalls++
		renewalCall = c.renewalCalls
	}
	c.mu.Unlock()
	c.changed.notify()

	if isCommitStatement(query) {
		resp := commitResponse{rowsAffected: 1}
		if commitRespond != nil {
			resp = commitRespond(commitCall, query)
		}
		if resp.hook != nil {
			resp.hook(ctx)
		}
		if resp.err != nil {
			return nil, resp.err
		}
		return renewalResult{rowsAffected: resp.rowsAffected, rowsAffectedErr: resp.rowsAffectedErr}, nil
	}
	if query != renewalStatement {
		return nil, errUnexpectedStatement
	}
	resp := renewalResponse{rowsAffected: 1}
	if respond != nil {
		resp = respond(renewalCall)
	}
	if resp.hook != nil {
		resp.hook(ctx)
	}
	switch {
	case resp.err != nil:
		return nil, resp.err
	case ctx.Err() != nil:
		return nil, fmt.Errorf("renewal fake: %w", ctx.Err())
	}
	return renewalResult{rowsAffected: resp.rowsAffected, rowsAffectedErr: resp.rowsAffectedErr}, nil
}

type renewalResult struct {
	rowsAffected    int64
	rowsAffectedErr error
}

func (renewalResult) LastInsertId() (int64, error) { return 0, errRenewalFakeMisuse }

func (r renewalResult) RowsAffected() (int64, error) { return r.rowsAffected, r.rowsAffectedErr }

// openHeartbeatFakePools returns Main on a claim fake answering one claimed row per claim, and
// Heartbeat on a renewal fake. The caller must call closePools.
func openHeartbeatFakePools() (pools *db.Pools, mainConn *claimFakeConnector, heartbeatConn *renewalFakeConnector, closePools func()) {
	mainConn, heartbeatConn = newClaimFakeConnector(), newRenewalFakeConnector()
	mainConn.respond = func(int) claimResponse {
		return claimResponse{row: []driver.Value{"task-1", []byte(`{"k":"v"}`), "lease-token-1", int64(1), "workflow-1"}}
	}
	pools = &db.Pools{Main: sql.OpenDB(mainConn), Heartbeat: sql.OpenDB(heartbeatConn)}
	closePools = func() {
		_ = pools.Main.Close()
		_ = pools.Heartbeat.Close()
	}
	return pools, mainConn, heartbeatConn, closePools
}

// newHeartbeatFakePools is openHeartbeatFakePools with the pools closed in t.Cleanup.
func newHeartbeatFakePools(t *testing.T) (pools *db.Pools, mainConn *claimFakeConnector, heartbeatConn *renewalFakeConnector) {
	t.Helper()
	pools, mainConn, heartbeatConn, closePools := openHeartbeatFakePools()
	t.Cleanup(closePools)
	return pools, mainConn, heartbeatConn
}

// ---------------------------------------------------------------------------
// Per-renewal bound fake (R-09): replaces Daemon.withRenewalBound. Each bound can be expired by
// hand, after which its context reports context.DeadlineExceeded, as a real WithTimeout does.
// ---------------------------------------------------------------------------

// boundContext is a test context.Context whose Err reports DeadlineExceeded once expired. It holds
// the inner context's methods, never the context itself.
type boundContext struct {
	deadline func() (time.Time, bool)
	done     <-chan struct{}
	innerErr func() error
	value    func(key any) any
	expired  atomic.Bool
}

func (b *boundContext) Deadline() (time.Time, bool) { return b.deadline() }
func (b *boundContext) Done() <-chan struct{}       { return b.done }
func (b *boundContext) Value(key any) any           { return b.value(key) }

func (b *boundContext) Err() error {
	err := b.innerErr()
	if err != nil && b.expired.Load() {
		return context.DeadlineExceeded
	}
	return err
}

// fakeRenewalBounds records each bound: its duration, its context and whether its CancelFunc ran.
type fakeRenewalBounds struct {
	created *signalCounter

	mu        sync.Mutex
	durations []time.Duration
	contexts  []*boundContext
	cancels   []context.CancelCauseFunc
	released  []*atomic.Bool
}

func newFakeRenewalBounds() *fakeRenewalBounds {
	return &fakeRenewalBounds{created: newSignalCounter()}
}

// withBound matches Daemon.withRenewalBound.
func (f *fakeRenewalBounds) withBound(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	inner, cancel := context.WithCancelCause(ctx)
	bc := &boundContext{deadline: inner.Deadline, done: inner.Done(), innerErr: inner.Err, value: inner.Value}
	released := &atomic.Bool{}
	f.mu.Lock()
	f.durations = append(f.durations, bound)
	f.contexts = append(f.contexts, bc)
	f.cancels = append(f.cancels, cancel)
	f.released = append(f.released, released)
	f.mu.Unlock()
	f.created.Add(1)
	return bc, func() {
		cancel(nil)
		released.Store(true)
	}
}

// waitCreated blocks until n bounds have been created.
func (f *fakeRenewalBounds) waitCreated(t *testing.T, n int64) {
	t.Helper()
	f.created.waitAtLeast(t, n)
}

func (f *fakeRenewalBounds) duration(i int) time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.durations[i]
}

// expire makes bound i report DeadlineExceeded: the flag is set first, then its context is
// cancelled, so no reader sees Done closed with Err() == context.Canceled.
func (f *fakeRenewalBounds) expire(i int) {
	f.mu.Lock()
	bc, cancel := f.contexts[i], f.cancels[i]
	f.mu.Unlock()
	bc.expired.Store(true)
	cancel(context.DeadlineExceeded)
}

// allReleased reports whether every bound's CancelFunc has run.
func (f *fakeRenewalBounds) allReleased() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.released {
		if !r.Load() {
			return false
		}
	}
	return true
}

func (f *fakeRenewalBounds) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.durations)
}

// ---------------------------------------------------------------------------
// Replaceable downstream step (R-09): replaces Daemon.handleClaimedTask.
// ---------------------------------------------------------------------------

// stepRecorder records the context accessors and Task of its first call. Its fields are written
// before entered closes, so reading them after <-entered is race-free. A blocking recorder waits for
// release or ctx.Done(), setting cancelled in the second case.
type stepRecorder struct {
	blocking bool

	ctxErr   func() error
	ctxCause func() error
	ctxDone  <-chan struct{}
	task     claimedTask

	calls     atomic.Int32
	entered   chan struct{}
	release   chan struct{}
	exited    chan struct{}
	cancelled atomic.Bool
}

func newStepRecorder(blocking bool) *stepRecorder {
	return &stepRecorder{
		blocking: blocking,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		exited:   make(chan struct{}),
	}
}

// step matches Daemon.handleClaimedTask.
func (s *stepRecorder) step(ctx context.Context, task claimedTask) (executionResult, bool) {
	if s.calls.Add(1) > 1 {
		return executionResult{}, false
	}
	s.ctxErr = ctx.Err
	s.ctxCause = func() error { return context.Cause(ctx) }
	s.ctxDone = ctx.Done()
	s.task = task
	close(s.entered)
	if s.blocking {
		select {
		case <-s.release:
		case <-ctx.Done():
			s.cancelled.Store(true)
		}
	}
	close(s.exited)
	return executionResult{}, false
}
