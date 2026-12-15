//go:build integration

package worker

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"cronos/internal/config"
	"cronos/internal/db"
)

// Bounds for the integration waits (F-002), so a lost wake fails the test with the bound named
// instead of hanging until the go test timeout. They derive from the success criteria: SC-001 (a
// committed notification is dispatched within 1 s) and SC-003 (listening is back and a follow-up is
// dispatched within 2 s of a termination). The initial readiness gate (dial, handshake, LISTEN)
// gets a 5 s margin, which no success criterion bounds ([ASSUMPTION] INTEGRATION_READINESS_BOUND_5S).
const (
	wakeBound      = time.Second     // SC-001
	reconnectBound = 2 * time.Second // SC-003
	readinessBound = 5 * time.Second // initial gate: margin only
)

// waitWithin blocks until cond holds, failing the test with what and the bound if d passes or the
// test context ends first. It uses b's close-and-replace channel like broadcast.waitUntil, which
// stays unbounded for the unit tests.
func waitWithin(t *testing.T, b *broadcast, d time.Duration, what string, cond func() bool) {
	t.Helper()
	timer := time.NewTimer(d)
	defer timer.Stop()
	for {
		b.mu.Lock()
		ch := b.ch
		b.mu.Unlock()
		if cond() {
			return
		}
		select {
		case <-ch:
		case <-timer.C:
			t.Fatalf("%s: not reached within %s", what, d)
		case <-t.Context().Done():
			t.Fatalf("%s: test context ended: %v", what, t.Context().Err())
		}
	}
}

// waitAtLeastWithin is waitAtLeast bounded by d.
func (c *signalCounter) waitAtLeastWithin(t *testing.T, n int64, d time.Duration) {
	t.Helper()
	waitWithin(t, c.changed, d, fmt.Sprintf("wake count ≥ %d", n), func() bool { return c.Load() >= n })
}

// waitForMessageCountWithin is waitForMessageCount bounded by d.
func (s *logStore) waitForMessageCountWithin(t *testing.T, msg string, n int, d time.Duration) {
	t.Helper()
	waitWithin(t, s.changed, d, fmt.Sprintf("%d × %q", n, msg), func() bool { return s.countMessage(msg) >= n })
}

// listenerTestURLs are connection strings for one temporary database, each with its own
// application_name so pg_stat_activity lookups can tell the listener's session from the others.
type listenerTestURLs struct {
	listenerApp string
	listen      string
	pool        string
	notify      string
}

// newListenerTestDatabase creates a temporary database from an admin connection on DATABASE_URL and
// drops it WITH (FORCE) in cleanup (research R-15). It skips only when DATABASE_URL is unset; any
// other failure fails the test ([ASSUMPTION] INTEGRATION_ROLE_HAS_CREATEDB,
// INTEGRATION_DATABASE_URL_IS_URL_FORM).
func newListenerTestDatabase(t *testing.T) listenerTestURLs {
	t.Helper()
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL not set, skipping integration test")
	}
	base, err := url.Parse(databaseURL)
	if err != nil || (base.Scheme != "postgres" && base.Scheme != "postgresql") {
		t.Fatalf("DATABASE_URL must be in postgres:// URL form for the listener integration tests (parse error: %v)", err)
	}

	admin, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("admin connection: %v", err)
	}
	name := fmt.Sprintf("cronos_listener_%016x", rand.Uint64())
	ident := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(t.Context(), "CREATE DATABASE "+ident); err != nil {
		if cerr := admin.Close(context.Background()); cerr != nil {
			t.Errorf("close admin connection: %v", cerr)
		}
		t.Fatalf("CREATE DATABASE %s (the DATABASE_URL role needs CREATEDB): %v", name, err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+ident+" WITH (FORCE)"); err != nil {
			t.Errorf("DROP DATABASE %s: %v", name, err)
		}
		if err := admin.Close(ctx); err != nil {
			t.Errorf("close admin connection: %v", err)
		}
	})

	withApp := func(suffix string) string {
		u := *base
		u.Path = "/" + name
		q := u.Query()
		q.Set("application_name", name+suffix)
		u.RawQuery = q.Encode()
		return u.String()
	}
	return listenerTestURLs{
		listenerApp: name + "_listen",
		listen:      withApp("_listen"),
		pool:        withApp("_pool"),
		notify:      withApp("_notify"),
	}
}

// listenerIntegration is a production Daemon (New, real listener) in its own database, with a
// counting wake handler, the recording logger, and a notifier connection.
type listenerIntegration struct {
	d        *Daemon
	logs     *logStore
	wakes    *signalCounter
	notifier *pgx.Conn
	urls     listenerTestURLs
	cancel   context.CancelFunc
	done     chan struct{} // closed when Run has returned; runErr is then set
	runErr   error
}

func newListenerIntegration(t *testing.T) *listenerIntegration {
	t.Helper()
	urls := newListenerTestDatabase(t)
	pools, err := db.Open(t.Context(), &config.Config{DatabaseURL: urls.pool, DBMaxOpenConns: 2})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if cerr := pools.Close(); cerr != nil {
			t.Errorf("close pools: %v", cerr)
		}
	})

	logger, logs := newRecordingLogger()
	f := &listenerIntegration{d: New(), logs: logs, wakes: newSignalCounter(), urls: urls}
	f.d.newSweepTicker = newFakeTicker().factory()
	f.d.newDrainTimer = newFakeDrainTimer().factory()
	f.d.onWake = func(context.Context) { f.wakes.Add(1) }
	f.d.onSweep = func(context.Context) {}
	f.d.newBackoffScanTicker = nil
	f.d.newReaperTicker = nil
	cfg := validConfig()
	cfg.DatabaseURL = urls.listen
	if err = f.d.Init(cfg, pools, logger, noopTracer()); err != nil {
		t.Fatalf("Init: %v", err)
	}

	f.notifier, err = pgx.Connect(t.Context(), urls.notify)
	if err != nil {
		t.Fatalf("notifier connection: %v", err)
	}
	t.Cleanup(func() {
		if err := f.notifier.Close(context.Background()); err != nil {
			t.Errorf("close notifier connection: %v", err)
		}
	})
	return f
}

// startGated starts Run and returns only after the readiness gate: listening is established and
// its establishment wake has been dispatched (R-15).
func (f *listenerIntegration) startGated(t *testing.T) {
	t.Helper()
	w0 := f.wakes.Load()
	ctx, cancel := context.WithCancel(t.Context())
	f.cancel, f.done = cancel, make(chan struct{})
	go func() {
		f.runErr = f.d.Run(ctx)
		close(f.done)
	}()
	t.Cleanup(func() {
		cancel()
		<-f.done
	})
	f.logs.waitForMessageCountWithin(t, msgEstablished, 1, readinessBound)
	f.wakes.waitAtLeastWithin(t, w0+1, readinessBound)
}

// notify commits pg_notify(channel, payload) from the notifier (autocommit).
func (f *listenerIntegration) notify(t *testing.T, channel, payload string) {
	t.Helper()
	if _, err := f.notifier.Exec(t.Context(), "SELECT pg_notify($1, $2)", channel, payload); err != nil {
		t.Fatalf("pg_notify(%q): %v", channel, err)
	}
}

// notifyAndAwait commits a task_eligible notification and waits for exactly one more dispatch.
func (f *listenerIntegration) notifyAndAwait(t *testing.T, payload string) {
	t.Helper()
	base := f.wakes.Load()
	f.notify(t, listenChannel, payload)
	f.wakes.waitAtLeastWithin(t, base+1, wakeBound)
}

// pollUntil re-evaluates cond every 10 ms until it holds or readinessBound passes. Every caller
// uses the same 5 s margin, so the bound is fixed rather than a parameter.
func pollUntil(t *testing.T, what string, cond func(ctx context.Context) bool) {
	t.Helper()
	const timeout = readinessBound
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !cond(ctx) {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: not reached within %s", what, timeout)
		case <-tick.C:
		}
	}
}

func TestListenerIntegration_CommittedNotificationWakes(t *testing.T) {
	f := newListenerIntegration(t)
	f.startGated(t)
	taskID := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x",
		rand.Uint32(), rand.Uint32N(1<<16), rand.Uint32N(1<<12), rand.Uint32N(1<<12), rand.Uint64N(1<<48))
	for _, payload := range []string{taskID, "", `arbitrary text with spaces, 'single' and "double" quotes`} {
		base := f.wakes.Load()
		f.notifyAndAwait(t, payload)
		if n := f.wakes.Load(); n != base+1 {
			t.Errorf("payload %q: %d wakes, want exactly 1", payload, n-base)
		}
	}
}

// TestListenerIntegration_RolledBackAndOtherChannelDoNotWake uses a marker: PostgreSQL delivers a
// session's notifications in commit order, so a wrongly delivered negative would arrive before the
// marker. If it arrived while its wake was still pending, the marker's wake would merge into it,
// so this can pass falsely but never fail falsely ([ASSUMPTION]
// MARKER_TECHNIQUE_MERGED_WAKE_ACCEPTED); TestListener_SubscribesOnlyTaskEligible backs it.
func TestListenerIntegration_RolledBackAndOtherChannelDoNotWake(t *testing.T) {
	f := newListenerIntegration(t)
	f.startGated(t)

	check := func(t *testing.T, negative func(t *testing.T)) {
		t.Helper()
		base := f.wakes.Load()
		negative(t)
		f.notify(t, listenChannel, "marker")
		f.wakes.waitAtLeastWithin(t, base+1, wakeBound)
		if n := f.wakes.Load(); n != base+1 {
			t.Errorf("%d wakes after the negative case and the marker, want exactly 1 (the marker's)", n-base)
		}
	}

	t.Run("rolled back", func(t *testing.T) {
		check(t, func(t *testing.T) {
			t.Helper()
			tx, err := f.notifier.Begin(t.Context())
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(t.Context(), "SELECT pg_notify($1, $2)", listenChannel, "neg"); err != nil {
				t.Fatalf("pg_notify: %v", err)
			}
			if err := tx.Rollback(t.Context()); err != nil {
				t.Fatalf("rollback: %v", err)
			}
		})
	})

	t.Run("other channel", func(t *testing.T) {
		check(t, func(t *testing.T) {
			t.Helper()
			f.notify(t, listenChannel+"_other", "neg")
		})
	})
}

// TestListenerIntegration_WakeLatency checks SC-001: each committed notification is dispatched
// within 1 s, committing each only after the previous dispatch so no wakes merge.
func TestListenerIntegration_WakeLatency(t *testing.T) {
	f := newListenerIntegration(t)
	f.startGated(t)
	const notifications = 100
	var slowest time.Duration
	for i := range notifications {
		base := f.wakes.Load()
		f.notify(t, listenChannel, strconv.Itoa(i))
		start := time.Now()
		f.wakes.waitAtLeastWithin(t, base+1, wakeBound)
		elapsed := time.Since(start)
		slowest = max(slowest, elapsed)
		if elapsed > wakeBound {
			t.Errorf("notification %d dispatched after %s, want ≤ 1s", i, elapsed)
		}
	}
	t.Logf("SC-001: slowest of %d notification-to-dispatch latencies: %s", notifications, slowest)
}

// TestListenerIntegration_ReconnectsAfterTermination checks SC-003: after pg_terminate_backend the
// listener re-establishes and a follow-up notification is dispatched within 2 s of the termination.
func TestListenerIntegration_ReconnectsAfterTermination(t *testing.T) {
	f := newListenerIntegration(t)
	f.startGated(t)
	excluded := []int32{} // terminated PIDs stay excluded across all trials

	findListener := func() int32 {
		var pid int32
		pollUntil(t, "one live listener backend", func(ctx context.Context) bool {
			rows, err := f.notifier.Query(ctx, `SELECT pid FROM pg_stat_activity
				WHERE datname = current_database()
				  AND application_name = $1
				  AND query = 'LISTEN task_eligible'
				  AND pid <> pg_backend_pid()
				  AND NOT (pid = ANY($2))`, f.urls.listenerApp, excluded)
			if err != nil {
				t.Fatalf("pg_stat_activity: %v", err)
			}
			pids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
			if err != nil {
				t.Fatalf("pg_stat_activity rows: %v", err)
			}
			if len(pids) == 1 {
				pid = pids[0]
				return true
			}
			return false
		})
		return pid
	}

	const trials = 20
	var slowest time.Duration
	for k := 1; k <= trials; k++ {
		pid := findListener()
		wT := f.wakes.Load()
		start := time.Now()
		if _, err := f.notifier.Exec(t.Context(), "SELECT pg_terminate_backend($1)", pid); err != nil {
			t.Fatalf("trial %d: pg_terminate_backend(%d): %v", k, pid, err)
		}
		excluded = append(excluded, pid)
		f.logs.waitForMessageCountWithin(t, msgEstablished, k+1, reconnectBound)
		f.wakes.waitAtLeastWithin(t, wT+1, reconnectBound) // the re-establishment wake
		f.notifyAndAwait(t, fmt.Sprint("after termination ", k))
		elapsed := time.Since(start)
		slowest = max(slowest, elapsed)
		if elapsed > reconnectBound {
			t.Errorf("trial %d: follow-up dispatched %s after termination, want ≤ 2s", k, elapsed)
		}
	}
	t.Logf("SC-003: slowest of %d termination-to-dispatch times: %s", trials, slowest)
}

// TestListenerIntegration_NoSessionAfterRun checks that no listener session remains once Run has
// returned, and that closing a reachable session wrote no close-failure warning.
func TestListenerIntegration_NoSessionAfterRun(t *testing.T) {
	f := newListenerIntegration(t)
	f.startGated(t)
	f.cancel()
	<-f.done
	if err := f.runErr; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	pollUntil(t, "no listener session", func(ctx context.Context) bool {
		var n int
		err := f.notifier.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND application_name = $1 AND pid <> pg_backend_pid()`,
			f.urls.listenerApp).Scan(&n)
		if err != nil {
			t.Fatalf("pg_stat_activity: %v", err)
		}
		return n == 0
	})
	if n := f.logs.countMessage(msgCloseFailed); n != 0 {
		t.Errorf("%d close-failure warnings, want 0", n)
	}
}
