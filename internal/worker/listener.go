// The listener turns task_eligible notifications into wakes on the Daemon's wake source. It keeps
// one connection of its own, opened from DATABASE_URL rather than taken from the Main or Heartbeat
// pool, so it never uses acquisition capacity and can reconnect while the pools are exhausted. It
// runs LISTEN task_eligible, then blocks for notifications without polling. A failure not caused
// by the stop closes the connection, logs one redacted warning and retries after a jittered delay
// that doubles from 1 s to 30 s. The stop ends it at any stage.

package worker

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	// listenChannel is the only channel the listener subscribes to, and the "channel" attribute of the
	// established entry. It must match the senders' pg_notify calls and listenStatement.
	listenChannel = "task_eligible"
	// listenStatement is the only SQL the listener runs. LISTEN takes an identifier, which cannot be a
	// bind parameter, so the statement is a fixed literal rather than built at run time.
	listenStatement = "LISTEN task_eligible"

	// Bounds of the nominal reconnect delay: 1 s after the first consecutive failure, doubling to a
	// 30 s cap; retryDelay adds jitter. The cap matches the default LISTEN_FALLBACK_SWEEP_SECONDS,
	// whose sweep covers notifications missed while disconnected. Constants, not configuration.
	listenerRetryInitialDelay = time.Second
	listenerRetryMaxDelay     = 30 * time.Second
	// listenerCloseTimeout bounds each close, counted from when closing starts rather than from the
	// stop (whose context is already cancelled), so an unreachable Datastore cannot hold up Run's
	// return or the next retry.
	listenerCloseTimeout = time.Second

	// Values of the "stage" attribute on "worker listener failed", naming where the session failed:
	// opening the connection, running LISTEN, or waiting on an established session.
	stageConnect   = "connect"
	stageSubscribe = "subscribe"
	stageWait      = "wait"
)

// listenConn is the part of a Datastore session the listener needs, so unit tests can use a fake
// instead of PostgreSQL. It mirrors pgx v5, which offers a blocking WaitForNotification rather than
// a notification channel. Every method must return once ctx is done.
type listenConn interface {
	// Exec runs one statement. The listener only passes listenStatement; taking the SQL as an argument
	// lets tests check that nothing else runs.
	Exec(ctx context.Context, sql string) error
	// WaitForNotification returns nil for each notification and an error when the wait ends any other
	// way. It returns no payload: a wake carries no Task identity.
	WaitForNotification(ctx context.Context) error
	// Close closes the session within ctx's deadline, even if the Datastore is unreachable. The
	// listener calls it exactly once per opened connection and only logs its error.
	Close(ctx context.Context) error
}

// listener produces the Daemon's wakes: one per notification and one per established subscription.
// It holds only the shared wake channel and its test seams; the context, logger, connection string
// and the connection itself belong to a single call of run.
type listener struct {
	// wake is the Daemon's wake channel (capacity 1). The listener only sends without blocking and
	// never closes it: a closed channel would make the loop log a closed source and stop dispatching
	// wakes.
	wake chan struct{}
	// connect opens one new session from connString, outside both pools: connectPgxListener in
	// production, a scripted fake in tests. The previous session is always closed first, so at most
	// one is open.
	connect func(ctx context.Context, connString string) (listenConn, error)
	// newRetryTimer creates the timer for one retry wait; tests replace it to fire retries by hand.
	newRetryTimer func(time.Duration) timerSource
	// randInt64N returns a value in [0, n) for retry jitter. It need not be cryptographic; tests pin it
	// to check both ends of the delay range.
	randInt64N func(n int64) int64
}

// signalWake requests a wake without blocking, so the listener keeps reading while a handler runs.
// A session that stops reading holds back PostgreSQL's shared notification queue, and once that
// queue is full every NOTIFY fails. The capacity-1 buffer folds a burst into one pending wake. That
// loses nothing: if the buffer is full, the wake in it has not been received yet, so its dispatch
// still follows this notification unless the stop wins first.
func (l *listener) signalWake() {
	select {
	case l.wake <- struct{}{}:
	default: // a wake is already pending and covers this notification
	}
}

// run listens until ctx is cancelled and never gives up: each failure the stop did not cause is
// logged and retried after a delay. The failure count resets once a session reaches LISTEN, so
// losing a long-healthy session retries within about a second instead of at the cap. If ctx is
// already cancelled on entry the listener never starts: no attempt and no log entry. Otherwise run
// logs "worker listener stopped" exactly once. It never ends Run or closes the wake channel.
func (l *listener) run(ctx context.Context, connString string, logger *slog.Logger) {
	if ctx.Err() != nil {
		return
	}
	defer logger.InfoContext(context.WithoutCancel(ctx), "worker listener stopped")
	redact := newRedactor(connString)
	failures := 0
	for {
		if ctx.Err() != nil {
			return
		}
		established, stage, err := l.listenOnce(ctx, connString, logger, redact)
		if ctx.Err() != nil {
			return // caused by the stop, whatever error pgx reported: no warning, no retry
		}
		if established {
			failures = 0
		}
		failures++
		delay := l.retryDelay(failures)
		logger.WarnContext(ctx, "worker listener failed",
			slog.String("stage", stage),
			slog.String("error", redact(err.Error())),
			slog.Duration("retry_delay", delay))
		if !l.waitRetry(ctx, delay) {
			return
		}
	}
}

// listenOnce runs one session: connect, LISTEN, wake once, then wake per notification until an
// error ends the wait. It always returns an error, reports whether LISTEN succeeded (run then
// resets the backoff) and names the failed stage. The connection is closed by the deferred
// closeConn before listenOnce returns, so run logs the warning and waits only after the close.
func (l *listener) listenOnce(ctx context.Context, connString string, logger *slog.Logger,
	redact func(string) string,
) (established bool, stage string, err error) {
	conn, err := l.connect(ctx, connString)
	if err != nil {
		return false, stageConnect, fmt.Errorf("worker listener: %w", err)
	}
	defer l.closeConn(ctx, conn, logger, redact)
	if err := conn.Exec(ctx, listenStatement); err != nil {
		return false, stageSubscribe, fmt.Errorf("worker listener: %w", err)
	}
	logger.InfoContext(ctx, "worker listener established", slog.String("channel", listenChannel))
	l.signalWake() // anything sent while not listening was never delivered: look now, not at the next sweep
	for {
		if err := conn.WaitForNotification(ctx); err != nil {
			return true, stageWait, fmt.Errorf("worker listener: %w", err)
		}
		l.signalWake()
	}
}

// closeConn closes conn under a fresh listenerCloseTimeout deadline. WithoutCancel keeps ctx's
// values but drops its cancellation, which at stop has already happened and would fail the close
// at once. A failing close is logged once, redacted, and otherwise ignored.
func (l *listener) closeConn(ctx context.Context, conn listenConn, logger *slog.Logger, redact func(string) string) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listenerCloseTimeout)
	defer cancel()
	if err := conn.Close(closeCtx); err != nil {
		logger.WarnContext(closeCtx, "worker listener close failed", slog.String("error", redact(err.Error())))
	}
}

// nominalRetryDelay is the un-jittered delay after the failures-th consecutive failure: 1, 2, 4,
// 8, 16, 30, 30… s. Counts at or past the cap return it without shifting, so a long outage cannot
// overflow.
func nominalRetryDelay(failures int) time.Duration {
	const capFailures = 6 // the 6th failure would shift to 32 s, past the cap
	if failures >= capFailures {
		return listenerRetryMaxDelay
	}
	return listenerRetryInitialDelay << max(failures-1, 0)
}

// retryDelay picks the actual delay uniformly from [nominal/2, nominal], both ends included. The
// random half spreads out Workers reconnecting after a Datastore restart; the fixed half limits a
// persistent failure to one attempt, and at most two warnings, per 15 s at the cap.
func (l *listener) retryDelay(failures int) time.Duration {
	nominal := nominalRetryDelay(failures)
	half := nominal / 2
	return half + time.Duration(l.randInt64N(int64(nominal-half)+1))
}

// waitRetry waits out delay and reports whether to retry; a stop ends the wait at once. select
// picks at random when the timer and the stop are ready together, so ctx is checked again after
// the timer fires, or one connect could follow the stop. No timer is created if ctx is already
// done, and every timer created is stopped.
func (l *listener) waitRetry(ctx context.Context, delay time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := l.newRetryTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
	}
	return ctx.Err() == nil
}

// newRedactor returns a function that replaces connString and its password, raw and in userinfo,
// query and path escaping, with "[REDACTED]". Error text may quote any of these, so pgx's own
// masking is not relied on. It is built in run, not Init, because pgconn.ParseConfig may read
// .pgpass and pg_service.conf, and Init does no I/O.
func newRedactor(connString string) func(string) string {
	pw := connStringPassword(connString)
	candidates := []string{connString, pw}
	if pw != "" {
		candidates = append(candidates,
			strings.TrimPrefix(url.UserPassword("u", pw).String(), "u:"),
			url.QueryEscape(pw),
			url.PathEscape(pw))
	}
	candidates = slices.DeleteFunc(candidates, func(c string) bool { return c == "" })
	// strings.Replacer tries patterns in argument order, so the longest go first and the URL is
	// replaced whole rather than just the password inside it. Ties sort by content so Compact can drop
	// duplicates.
	slices.SortFunc(candidates, func(a, b string) int {
		return cmp.Or(cmp.Compare(len(b), len(a)), strings.Compare(a, b))
	})
	candidates = slices.Compact(candidates)
	pairs := make([]string, 0, 2*len(candidates))
	for _, c := range candidates {
		pairs = append(pairs, c, "[REDACTED]")
	}
	replacer := strings.NewReplacer(pairs...)
	return replacer.Replace
}

// connStringPassword finds the password with pgx's parser, which handles URL and keyword/value
// forms. If pgx rejects the string (say, a bad sslmode), net/url is tried, so the connect error it
// causes can still be redacted. It returns "" when neither finds one.
func connStringPassword(connString string) string {
	if cfg, err := pgconn.ParseConfig(connString); err == nil {
		return cfg.Password
	}
	u, err := url.Parse(connString)
	if err != nil || u.User == nil {
		return ""
	}
	pw, _ := u.User.Password()
	return pw
}

// pgxListenConn is the production listenConn over one raw *pgx.Conn. database/sql is not used: it
// cannot reach notifications without going through a pool connection.
type pgxListenConn struct {
	conn *pgx.Conn
}

// connectPgxListener opens one session with pgx.Connect, outside any pool but from the same
// DATABASE_URL, so with the pools' TLS and authentication settings. pgx honours ctx through
// dialling and the handshake, so a stop interrupts it.
func connectPgxListener(ctx context.Context, connString string) (listenConn, error) {
	conn, err := pgx.Connect(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("listener connect: %w", err)
	}
	return &pgxListenConn{conn: conn}, nil
}

// Exec runs sql with no arguments, so pgx uses the simple protocol and nothing is prepared or
// cached on the session.
func (c *pgxListenConn) Exec(ctx context.Context, sql string) error {
	if _, err := c.conn.Exec(ctx, sql); err != nil {
		return fmt.Errorf("listener subscribe: %w", err)
	}
	return nil
}

// WaitForNotification blocks inside pgx until a notification or an error, and discards the
// notification so its payload never reaches the listener. Cancelling ctx ends the read but leaves
// the connection open for Close.
func (c *pgxListenConn) WaitForNotification(ctx context.Context) error {
	if _, err := c.conn.WaitForNotification(ctx); err != nil {
		return fmt.Errorf("listener wait: %w", err)
	}
	return nil
}

// Close closes the connection, then waits for pgx to release the socket. After a read or Exec
// error pgx closes in the background and Conn.Close returns nil at once, so without the
// CleanupDone wait the socket could outlive Run. Both steps are bounded by ctx.
func (c *pgxListenConn) Close(ctx context.Context) error {
	if err := c.conn.Close(ctx); err != nil {
		return fmt.Errorf("listener close: %w", err)
	}
	select {
	case <-c.conn.PgConn().CleanupDone():
		return nil
	case <-ctx.Done():
		return fmt.Errorf("listener close: %w", ctx.Err())
	}
}
