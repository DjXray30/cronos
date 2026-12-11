package worker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"testing"

	"cronos/internal/db"
)

// ---------------------------------------------------------------------------
// Narrow scan fake (019 research R-09): a database/sql driver that answers only
// backoffResumptionStatement through ExecContext, counts connections and records every statement.
// It never returns driver.ErrBadConn, so database/sql never retries and the counts stay exact.
// ---------------------------------------------------------------------------

var errScanFakeMisuse = errors.New("scan fake: unsupported call")

// scanResponse is the fake's answer to one scan. hook runs first; if it returns with ctx ended
// and no err is set, the conn returns ctx.Err().
type scanResponse struct {
	rows            int64
	err             error
	rowsAffectedErr error
	hook            func(ctx context.Context)
}

// scanFakeConnector is a driver.Connector whose connections answer only backoffResumptionStatement.
type scanFakeConnector struct {
	mu         sync.Mutex
	connects   int
	statements []recordedStatement
	respond    func(call int) scanResponse
	changed    *broadcast
}

func newScanFakeConnector() *scanFakeConnector {
	return &scanFakeConnector{changed: newBroadcast()}
}

func (c *scanFakeConnector) connections() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connects
}

func (c *scanFakeConnector) recorded() []recordedStatement {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]recordedStatement(nil), c.statements...)
}

func (c *scanFakeConnector) Connect(context.Context) (driver.Conn, error) {
	c.mu.Lock()
	c.connects++
	c.mu.Unlock()
	return &scanFakeConn{c: c}, nil
}

func (*scanFakeConnector) Driver() driver.Driver { return scanFakeDriver{} }

type scanFakeDriver struct{}

func (scanFakeDriver) Open(string) (driver.Conn, error) { return nil, errScanFakeMisuse }

type scanFakeConn struct{ c *scanFakeConnector }

func (*scanFakeConn) Prepare(string) (driver.Stmt, error)      { return nil, errUnexpectedStatement }
func (*scanFakeConn) Close() error                             { return nil }
func (*scanFakeConn) Begin() (driver.Tx, error)                { return nil, errScanFakeMisuse }
func (*scanFakeConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (f *scanFakeConn) ExecContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Result, error) {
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
	defer c.changed.notify()

	if query != backoffResumptionStatement {
		return nil, errUnexpectedStatement
	}
	var resp scanResponse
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
		return nil, fmt.Errorf("scan fake: %w", ctx.Err())
	}
	return scanFakeResult(resp), nil
}

type scanFakeResult scanResponse

func (r scanFakeResult) RowsAffected() (int64, error) { return r.rows, r.rowsAffectedErr }
func (scanFakeResult) LastInsertId() (int64, error)   { return 0, errScanFakeMisuse }

// newScanFakeDB opens a *sql.DB with one connection on c, closed in t.Cleanup.
func newScanFakeDB(t *testing.T, c *scanFakeConnector) *sql.DB {
	t.Helper()
	sqlDB := sql.OpenDB(c)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close scan fake pool: %v", err)
		}
	})
	return sqlDB
}

// newScanFakePools returns both pools on separate scan fakes, for the Main-pool-only check.
func newScanFakePools(t *testing.T) (pools *db.Pools, mainConn, heartbeatConn *scanFakeConnector) {
	t.Helper()
	mainConn, heartbeatConn = newScanFakeConnector(), newScanFakeConnector()
	pools = &db.Pools{Main: newScanFakeDB(t, mainConn), Heartbeat: newScanFakeDB(t, heartbeatConn)}
	return pools, mainConn, heartbeatConn
}
