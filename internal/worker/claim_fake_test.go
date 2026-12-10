package worker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// Narrow claim fake (015 research R-11): a database/sql driver that answers only claimStatement
// through a per-call response function, counts connections and transaction steps, and can fail
// at each step. It never returns driver.ErrBadConn, so database/sql never retries and the counts
// stay exact.
// ---------------------------------------------------------------------------

var (
	errUnexpectedStatement = errors.New("claim fake: unexpected statement")
	errClaimFakeMisuse     = errors.New("claim fake: unsupported call")
)

// recordedStatement is one statement the fake received, with its bound arguments.
type recordedStatement struct {
	query string
	args  []driver.Value
}

// claimResponse is the fake's answer to one claim statement. Neither row nor err set means zero
// rows. hook runs before the answer, outside the fake's mutex.
type claimResponse struct {
	row     []driver.Value
	err     error
	nextErr error
	hook    func(ctx context.Context)
}

// claimFakeConnector is a driver.Connector whose connections answer only claimStatement.
type claimFakeConnector struct {
	mu          sync.Mutex
	connects    int
	begins      int
	commits     int
	rollbacks   int
	statements  []recordedStatement
	respond     func(call int) claimResponse
	beginErr    error
	commitErr   error
	rollbackErr error
	// changed is notified after every recorded statement, so tests can wait without sleeping.
	changed *broadcast
}

func newClaimFakeConnector() *claimFakeConnector {
	return &claimFakeConnector{changed: newBroadcast()}
}

type claimFakeCounts struct{ connects, begins, commits, rollbacks int }

func (c *claimFakeConnector) counts() claimFakeCounts {
	c.mu.Lock()
	defer c.mu.Unlock()
	return claimFakeCounts{c.connects, c.begins, c.commits, c.rollbacks}
}

func (c *claimFakeConnector) recorded() []recordedStatement {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]recordedStatement(nil), c.statements...)
}

// waitForStatements blocks until at least n statements are recorded.
func (c *claimFakeConnector) waitForStatements(t *testing.T, n int) {
	t.Helper()
	c.changed.waitUntil(t, func() bool { return len(c.recorded()) >= n })
}

func (c *claimFakeConnector) Connect(context.Context) (driver.Conn, error) {
	c.mu.Lock()
	c.connects++
	c.mu.Unlock()
	return &claimFakeConn{c: c}, nil
}

func (*claimFakeConnector) Driver() driver.Driver { return claimFakeDriver{} }

type claimFakeDriver struct{}

func (claimFakeDriver) Open(string) (driver.Conn, error) { return nil, errClaimFakeMisuse }

type claimFakeConn struct{ c *claimFakeConnector }

func (*claimFakeConn) Prepare(string) (driver.Stmt, error) { return nil, errClaimFakeMisuse }
func (*claimFakeConn) Close() error                        { return nil }
func (*claimFakeConn) Begin() (driver.Tx, error)           { return nil, errClaimFakeMisuse }

// CheckNamedValue accepts every argument unchanged, as pgx does, so recorded values keep their Go
// types.
func (*claimFakeConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (f *claimFakeConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c := f.c
	c.mu.Lock()
	defer c.mu.Unlock()
	c.begins++
	if c.beginErr != nil {
		return nil, c.beginErr
	}
	return &claimFakeTx{c: c}, nil
}

func (f *claimFakeConn) QueryContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Rows, error) {
	c := f.c
	args := make([]driver.Value, len(named))
	for i, nv := range named {
		args[i] = nv.Value
	}
	c.mu.Lock()
	c.statements = append(c.statements, recordedStatement{query: query, args: args})
	call := len(c.statements)
	respond := c.respond
	c.mu.Unlock()
	c.changed.notify()

	if query != claimStatement {
		return nil, errUnexpectedStatement
	}
	var resp claimResponse
	if respond != nil {
		resp = respond(call)
	}
	if resp.hook != nil {
		resp.hook(ctx)
	}
	switch {
	case resp.err != nil:
		return nil, resp.err
	case ctx.Err() != nil:
		return nil, fmt.Errorf("claim fake: %w", ctx.Err())
	}
	return &claimFakeRows{row: resp.row, nextErr: resp.nextErr}, nil
}

type claimFakeTx struct{ c *claimFakeConnector }

func (tx *claimFakeTx) Commit() error {
	tx.c.mu.Lock()
	defer tx.c.mu.Unlock()
	tx.c.commits++
	return tx.c.commitErr
}

func (tx *claimFakeTx) Rollback() error {
	tx.c.mu.Lock()
	defer tx.c.mu.Unlock()
	tx.c.rollbacks++
	return tx.c.rollbackErr
}

type claimFakeRows struct {
	row     []driver.Value
	nextErr error
	done    bool
}

func (*claimFakeRows) Columns() []string {
	return []string{"id", "payload", "lease_token", "attempt_count", "workflow_id"}
}
func (*claimFakeRows) Close() error { return nil }

func (r *claimFakeRows) Next(dest []driver.Value) error {
	if r.done || r.row == nil {
		if r.nextErr != nil && !r.done {
			r.done = true
			return r.nextErr
		}
		return io.EOF
	}
	r.done = true
	copy(dest, r.row)
	return nil
}

// newClaimFakeDB opens a *sql.DB on connector, closed in t.Cleanup.
func newClaimFakeDB(t *testing.T, connector *claimFakeConnector) *sql.DB {
	t.Helper()
	sqlDB := sql.OpenDB(connector)
	t.Cleanup(func() {
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close fake pool: %v", err)
		}
	})
	return sqlDB
}

// newClaimFakePools returns both pools on separate claim fakes (Main answering zero rows unless
// its respond is set), closed in t.Cleanup.
func newClaimFakePools(t *testing.T) (pools *db.Pools, mainConn, heartbeatConn *claimFakeConnector) {
	t.Helper()
	mainConn, heartbeatConn = newClaimFakeConnector(), newClaimFakeConnector()
	pools = &db.Pools{Main: newClaimFakeDB(t, mainConn), Heartbeat: newClaimFakeDB(t, heartbeatConn)}
	return pools, mainConn, heartbeatConn
}
