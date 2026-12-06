package workflow

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"sync"
	"testing"
)

var (
	// errUnexpectedCall is returned by recordingHandle, which must never be called.
	errUnexpectedCall = errors.New("unexpected datastore call")
	// errFakeDriverMisuse is returned by fake driver methods that the stores never use.
	errFakeDriverMisuse = errors.New("fake driver: unsupported call")
	// errNoScriptedResult is returned when a test scripted fewer results than queries.
	errNoScriptedResult = errors.New("fake driver: no scripted result left")
)

// recordingHandle counts QueryContext calls and fails every one of them.
type recordingHandle struct {
	calls int
}

func (h *recordingHandle) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	h.calls++
	return nil, errUnexpectedCall
}

// fakeDatastoreError stands in for a driver error such as *pgconn.PgError.
type fakeDatastoreError struct {
	msg string
}

func (e *fakeDatastoreError) Error() string { return e.msg }

// scriptedResult is the outcome of one query: rows, or an error.
// hook, when set, runs inside the query before the outcome is returned.
// nextErr, when set, is returned by Next after the last row instead of io.EOF;
// nextHook runs just before that. closeErr is returned by the rows' Close;
// closeHook runs just before that.
type scriptedResult struct {
	columns   []string
	rows      [][]driver.Value
	err       error
	hook      func()
	nextErr   error
	nextHook  func()
	closeErr  error
	closeHook func()
}

// recordedQuery is one query the driver received.
type recordedQuery struct {
	sql  string
	args []any
}

// fakeDB is a scripted database/sql driver. Results are consumed in query order.
// It never returns driver.ErrBadConn, so database/sql never retries.
type fakeDB struct {
	mu        sync.Mutex
	results   []scriptedResult
	commitErr error
	// rollbackErr is returned by every driver-level Rollback.
	rollbackErr error
	queries     []recordedQuery
	begins      int
	commits     int
	rollbacks   int
}

// newFakeDB returns a real *sql.DB backed by the scripted driver.
func newFakeDB(t *testing.T, results ...scriptedResult) (*sql.DB, *fakeDB) {
	t.Helper()
	f := &fakeDB{results: results}
	db := sql.OpenDB(fakeConnector{f: f})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db, f
}

func (f *fakeDB) counts() (begins, commits, rollbacks int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.begins, f.commits, f.rollbacks
}

func (f *fakeDB) recorded() []recordedQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedQuery(nil), f.queries...)
}

type fakeConnector struct {
	f *fakeDB
}

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakeConn{f: c.f}, nil
}

func (fakeConnector) Driver() driver.Driver { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) {
	return nil, errFakeDriverMisuse
}

type fakeConn struct {
	f *fakeDB
}

func (*fakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errFakeDriverMisuse
}

func (*fakeConn) Close() error { return nil }

func (c *fakeConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *fakeConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	c.f.begins++
	return fakeTx{f: c.f}, nil
}

// CheckNamedValue accepts every argument unchanged, as pgx does.
func (*fakeConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c *fakeConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.f.mu.Lock()
	values := make([]any, len(args))
	for i := range args {
		values[i] = args[i].Value
	}
	c.f.queries = append(c.f.queries, recordedQuery{sql: query, args: values})
	if len(c.f.results) == 0 {
		c.f.mu.Unlock()
		return nil, errNoScriptedResult
	}
	r := c.f.results[0]
	c.f.results = c.f.results[1:]
	c.f.mu.Unlock()

	if r.hook != nil {
		r.hook()
	}
	if r.err != nil {
		return nil, r.err
	}
	return &fakeRows{r: r}, nil
}

type fakeTx struct {
	f *fakeDB
}

func (tx fakeTx) Commit() error {
	tx.f.mu.Lock()
	defer tx.f.mu.Unlock()
	tx.f.commits++
	return tx.f.commitErr
}

func (tx fakeTx) Rollback() error {
	tx.f.mu.Lock()
	defer tx.f.mu.Unlock()
	tx.f.rollbacks++
	return tx.f.rollbackErr
}

type fakeRows struct {
	r    scriptedResult
	next int
}

func (r *fakeRows) Columns() []string { return r.r.columns }

func (r *fakeRows) Close() error {
	if r.r.closeHook != nil {
		r.r.closeHook()
	}
	return r.r.closeErr
}

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.next >= len(r.r.rows) {
		if r.r.nextErr == nil {
			return io.EOF
		}
		if r.r.nextHook != nil {
			r.r.nextHook()
		}
		return r.r.nextErr
	}
	copy(dest, r.r.rows[r.next])
	r.next++
	return nil
}
