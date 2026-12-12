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
)

// ---------------------------------------------------------------------------
// Narrow reap fake (020 research R-10): a database/sql driver that answers only
// expiryEnforcementStatement through ExecContext, counts connections and records every statement.
// It never returns driver.ErrBadConn, so database/sql never retries and the counts stay exact.
// ---------------------------------------------------------------------------

var errReapFakeMisuse = errors.New("reap fake: unsupported call")

// reapResponse is the fake's answer to one reap step. hook runs first, with the statement's
// context; if it returns with ctx ended and no err is set, the conn returns ctx.Err().
type reapResponse struct {
	rows            int64
	err             error
	rowsAffectedErr error
	hook            func(ctx context.Context)
}

// reapFakeConnector is a driver.Connector whose connections answer only expiryEnforcementStatement.
// respond answers call i (0-based); nil answers (0, nil).
type reapFakeConnector struct {
	connects atomic.Int32
	changed  *broadcast
	respond  func(call int) reapResponse

	mu         sync.Mutex
	statements []recordedStatement
}

func newReapFakeConnector(respond func(call int) reapResponse) *reapFakeConnector {
	return &reapFakeConnector{changed: newBroadcast(), respond: respond}
}

// connections returns how many connections database/sql has opened on the fake.
func (c *reapFakeConnector) connections() int { return int(c.connects.Load()) }

// recorded returns a copy of every statement received so far, in order.
func (c *reapFakeConnector) recorded() []recordedStatement {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]recordedStatement(nil), c.statements...)
}

func (c *reapFakeConnector) Connect(context.Context) (driver.Conn, error) {
	c.connects.Add(1)
	c.changed.notify()
	return &reapFakeConn{c: c}, nil
}

func (*reapFakeConnector) Driver() driver.Driver { return reapFakeDriver{} }

type reapFakeDriver struct{}

func (reapFakeDriver) Open(string) (driver.Conn, error) { return nil, errReapFakeMisuse }

type reapFakeConn struct{ c *reapFakeConnector }

func (*reapFakeConn) Prepare(string) (driver.Stmt, error)      { return nil, errUnexpectedStatement }
func (*reapFakeConn) Close() error                             { return nil }
func (*reapFakeConn) Begin() (driver.Tx, error)                { return nil, errReapFakeMisuse }
func (*reapFakeConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (f *reapFakeConn) ExecContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Result, error) {
	c := f.c
	args := make([]driver.Value, len(named))
	for i, nv := range named {
		args[i] = nv.Value
	}
	c.mu.Lock()
	call := len(c.statements)
	c.statements = append(c.statements, recordedStatement{query: query, args: args})
	c.mu.Unlock()
	defer c.changed.notify()

	if collapseWhitespace(query) != collapseWhitespace(expiryEnforcementStatement) {
		return nil, errUnexpectedStatement
	}
	var resp reapResponse
	if c.respond != nil {
		resp = c.respond(call)
	}
	if resp.hook != nil {
		resp.hook(ctx)
	}
	switch {
	case resp.err != nil:
		return nil, resp.err
	case ctx.Err() != nil:
		return nil, fmt.Errorf("reap fake: %w", ctx.Err())
	}
	return reapFakeResult(resp), nil
}

type reapFakeResult reapResponse

func (r reapFakeResult) RowsAffected() (int64, error) { return r.rows, r.rowsAffectedErr }
func (reapFakeResult) LastInsertId() (int64, error)   { return 0, errReapFakeMisuse }

// newReapFakeDB opens a *sql.DB with one connection on c, closed in t.Cleanup.
func newReapFakeDB(t *testing.T, c *reapFakeConnector) *sql.DB {
	t.Helper()
	sqlDB := sql.OpenDB(c)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close reap fake pool: %v", err)
		}
	})
	return sqlDB
}

// requestStopNotRunning raises the stop request exactly as Shutdown's request step does while
// Running: under d.mu, close stopRequested once and mark it requested. It is for a Daemon that is
// Initialized but never Run, where Shutdown would move straight to Stopped without closing
// stopRequested (so raiseStop would wait forever).
func requestStopNotRunning(td *testDaemon) {
	td.d.mu.Lock()
	defer td.d.mu.Unlock()
	if !td.d.shutdownRequested {
		close(td.d.stopRequested)
		td.d.shutdownRequested = true
	}
}
