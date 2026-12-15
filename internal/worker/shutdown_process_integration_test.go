//go:build integration

package worker

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// TC-I-011 (023 research R-06): the built cronos binary, run as a separate --role=worker process
// against a fresh migrated Datastore per trial and a local webhook receiver, stopped with real
// signals. TC-148 (TC-30), TC-149 (TC-31) and TC-150. Every wait is on an event (a log line, a
// receiver request, a row, the exit, pg_stat_activity), except TC-149's wait for a Lease to expire
// on the Datastore clock.
// ---------------------------------------------------------------------------

const (
	shutdownTrials = 10

	// drainShutdownTimeout is SHUTDOWN_TIMEOUT_SECONDS for the TC-30 family, long enough that no
	// clean drain hits it; forcedShutdownTimeout is the TC-31 family's (docs/09 test value).
	drainShutdownTimeout  = 15
	forcedShutdownTimeout = 3
	reaperIntervalSeconds = 1
	heartbeatIntervalSecs = 1

	// processReadyBound covers process start-up: config, two pool pings and the loop's first
	// entry. It is a margin, not a success criterion.
	processReadyBound = 15 * time.Second
	// exitAfterEventBound is SC-001 (exit after the final webhook answer) and SC-005 (exit after
	// an idle signal, sessions gone after exit).
	exitAfterEventBound = 2 * time.Second
	// forcedExitMin and forcedExitMax are SC-002's window with SHUTDOWN_TIMEOUT_SECONDS=3.
	forcedExitMin = forcedShutdownTimeout * time.Second
	forcedExitMax = forcedExitMin + 2*time.Second
	// exitWaitBound only stops a hung process from hanging the test; each test asserts its own
	// bound on the recorded exit instant.
	exitWaitBound = 30 * time.Second

	msgLoopStopped      = "worker loop stopped"
	msgShutdownExiting  = "received shutdown signal, exiting"
	msgDeadlineExceeded = "worker shutdown deadline exceeded"
	forcedExitStderr    = "Error: worker daemon: worker: shutdown deadline exceeded after SHUTDOWN_TIMEOUT_SECONDS (3s)"

	receiverEndedReleased  = "released"
	receiverEndedCancelled = "cancelled"
)

// ---------------------------------------------------------------------------
// The binary and its environment.
// ---------------------------------------------------------------------------

// buildCronos builds cronos/cmd/cronos into a temporary directory and returns the binary's path.
// It skips when DATABASE_URL is unset, like every integration test, and fails (never skips) when
// the Go toolchain is missing, so a misconfigured CI cannot pass silently.
func buildCronos(t *testing.T) string {
	t.Helper()
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL not set, skipping integration test")
	}
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("the process-level tests build cronos and need the go tool on PATH: %v", err)
	}
	bin := filepath.Join(t.TempDir(), "cronos")
	// #nosec G204 -- fixed program (the go tool) with an argument list built here.
	cmd := exec.CommandContext(t.Context(), goTool, "build", "-o", bin, "cronos/cmd/cronos")
	cmd.Dir = filepath.Join("..", "..")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build cronos/cmd/cronos: %v\n%s", err, out)
	}
	return bin
}

// withApplicationName returns rawURL with its application_name query parameter set to name.
func withApplicationName(t *testing.T, rawURL, name string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse database URL: %v", err)
	}
	q := u.Query()
	q.Set("application_name", name)
	u.RawQuery = q.Encode()
	return u.String()
}

// workerEnv is the Worker process's whole environment: nothing is inherited, so the test's own
// DATABASE_URL cannot leak into the child. Every other setting keeps its config default.
func workerEnv(databaseURL string, shutdownTimeout, maxAttempts int) []string {
	return []string{
		"DATABASE_URL=" + databaseURL,
		"SHUTDOWN_TIMEOUT_SECONDS=" + strconv.Itoa(shutdownTimeout),
		"LEASE_TTL_SECONDS=3",
		"HEARTBEAT_INTERVAL_SECONDS=" + strconv.Itoa(heartbeatIntervalSecs),
		"REAPER_INTERVAL_SECONDS=" + strconv.Itoa(reaperIntervalSeconds),
		"LISTEN_FALLBACK_SWEEP_SECONDS=2",
		"MAX_TASK_ATTEMPTS=" + strconv.Itoa(maxAttempts),
	}
}

// ---------------------------------------------------------------------------
// The Worker process.
// ---------------------------------------------------------------------------

// processLogLine is one JSON line the process wrote to stdout.
type processLogLine struct {
	level string
	msg   string
	raw   string
}

// workerProcess is one running cronos --role=worker. Its stdout is read to EOF before exited is
// closed, so once exited is closed the exit status, the exit instant, stderr and the whole log are
// complete ([ASSUMPTION] EXITED_AFTER_STDOUT_EOF).
type workerProcess struct {
	cmd    *exec.Cmd
	stdout *os.File
	stderr bytes.Buffer

	changed    *broadcast
	mu         sync.Mutex
	lines      []processLogLine
	stdoutDone chan struct{}

	exited chan struct{}
	// state and exitAt are written once, before exited is closed.
	state  *os.ProcessState
	exitAt time.Time
}

// startWorkerProcess runs bin --role=worker with env. The child holds the only write end of its
// stdout pipe, so the reader sees EOF exactly when the child exits. Cleanup kills a process that
// is still running and waits for both helper goroutines.
func startWorkerProcess(t *testing.T, bin string, env []string) *workerProcess {
	t.Helper()
	return startCronosProcess(t, bin, "worker", env)
}

// startCronosProcess is startWorkerProcess for any --role value.
func startCronosProcess(t *testing.T, bin, role string, env []string) *workerProcess {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	p := &workerProcess{
		stdout: r, changed: newBroadcast(),
		stdoutDone: make(chan struct{}), exited: make(chan struct{}),
	}
	// #nosec G204 -- the binary this test just built, with a fixed role argument. The context only kills a
	// process that outlives its test, which cleanup would also do.
	p.cmd = exec.CommandContext(t.Context(), bin, "--role="+role)
	p.cmd.Env = env
	p.cmd.Stdout = w
	p.cmd.Stderr = &p.stderr
	if err := p.cmd.Start(); err != nil {
		_ = r.Close()
		_ = w.Close()
		t.Fatalf("start cronos: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Errorf("close the test's copy of the stdout write end: %v", err)
	}
	go p.scan()
	go p.wait()
	t.Cleanup(func() {
		select {
		case <-p.exited:
		default:
			if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Errorf("kill cronos: %v", err)
			}
		}
		<-p.exited
		_ = r.Close()
	})
	return p
}

// scan records every stdout line until EOF.
func (p *workerProcess) scan() {
	defer close(p.stdoutDone)
	sc := bufio.NewScanner(p.stdout)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	for sc.Scan() {
		line := processLogLine{raw: sc.Text()}
		var fields map[string]any
		if json.Unmarshal(sc.Bytes(), &fields) == nil {
			line.level, _ = fields["level"].(string)
			line.msg, _ = fields["msg"].(string)
		}
		p.mu.Lock()
		p.lines = append(p.lines, line)
		p.mu.Unlock()
		p.changed.notify()
	}
}

// wait records the exit status and instant, waits for stdout's EOF, then closes exited.
func (p *workerProcess) wait() {
	_ = p.cmd.Wait() // the status is read from ProcessState
	p.state, p.exitAt = p.cmd.ProcessState, time.Now()
	<-p.stdoutDone
	close(p.exited)
	p.changed.notify()
}

func (p *workerProcess) logs() []processLogLine {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]processLogLine(nil), p.lines...)
}

func (p *workerProcess) hasLog(msg string) bool {
	return slices.ContainsFunc(p.logs(), func(l processLogLine) bool { return l.msg == msg })
}

// waitForLog waits, bounded, for an entry with msg.
func (p *workerProcess) waitForLog(t *testing.T, msg string, bound time.Duration) {
	t.Helper()
	waitWithin(t, p.changed, bound, fmt.Sprintf("cronos log %q", msg), func() bool {
		if p.hasLog(msg) {
			return true
		}
		select {
		case <-p.exited:
			t.Fatalf("cronos exited before logging %q; stdout:\n%s\nstderr:\n%s", msg, p.stdoutText(), p.stderr.String())
		default:
		}
		return false
	})
}

// signal sends sig and returns the instant taken immediately before sending it, so a span measured
// from it can only be longer than the true one.
func (p *workerProcess) signal(t *testing.T, sig syscall.Signal) time.Time {
	t.Helper()
	at := time.Now()
	if err := p.cmd.Process.Signal(sig); err != nil {
		t.Fatalf("send %v: %v", sig, err)
	}
	return at
}

// waitExit waits, bounded, until the process has exited and its stdout reached EOF.
func (p *workerProcess) waitExit(t *testing.T) {
	t.Helper()
	timer := time.NewTimer(exitWaitBound)
	defer timer.Stop()
	select {
	case <-p.exited:
	case <-timer.C:
		t.Fatalf("cronos did not exit within %s; stdout so far:\n%s", exitWaitBound, p.stdoutText())
	case <-t.Context().Done():
		t.Fatalf("test context ended waiting for cronos to exit: %v", t.Context().Err())
	}
}

func (p *workerProcess) stdoutText() string {
	var b strings.Builder
	for _, l := range p.logs() {
		b.WriteString(l.raw)
		b.WriteByte('\n')
	}
	return b.String()
}

// logIndex returns the index of the first entry with msg, or -1.
func (p *workerProcess) logIndex(msg string) int {
	return slices.IndexFunc(p.logs(), func(l processLogLine) bool { return l.msg == msg })
}

// ---------------------------------------------------------------------------
// The held webhook receiver.
// ---------------------------------------------------------------------------

// heldReceiver is a recordingReceiver whose request n waits until release(n, status) or until the
// request's context ends, and records which ended it ([ASSUMPTION] RECEIVER_COMPLETION_SYNC).
type heldReceiver struct {
	rr      *recordingReceiver
	url     string
	changed *broadcast

	mu       sync.Mutex
	releases map[int]chan struct{}
	statuses map[int]int
	ended    map[int]string
}

// newHeldReceiver starts the receiver. Call it before starting any Worker process, so cleanup
// kills the Workers before the server's Close waits on their held requests.
func newHeldReceiver(t *testing.T) *heldReceiver {
	t.Helper()
	h := &heldReceiver{
		changed:  newBroadcast(),
		releases: map[int]chan struct{}{}, statuses: map[int]int{}, ended: map[int]string{},
	}
	h.rr = newRecordingReceiver(h.answer)
	h.url = startReceiver(t, h.rr)
	return h
}

func (h *heldReceiver) releaseChan(n int) chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	ch, ok := h.releases[n]
	if !ok {
		ch = make(chan struct{})
		h.releases[n] = ch
	}
	return ch
}

// receiverBody is the body request n is answered with.
func receiverBody(n int) string { return fmt.Sprintf("answer %d", n) }

func (h *heldReceiver) answer(n int, r *http.Request) (status int, body string) {
	release := h.releaseChan(n)
	select {
	case <-release:
		h.mu.Lock()
		status = h.statuses[n]
		h.ended[n] = receiverEndedReleased
		h.mu.Unlock()
		h.changed.notify()
		return status, receiverBody(n)
	case <-r.Context().Done():
		h.mu.Lock()
		h.ended[n] = receiverEndedCancelled
		h.mu.Unlock()
		h.changed.notify()
		return http.StatusServiceUnavailable, ""
	}
}

// release answers request n with status and returns the instant taken immediately before.
func (h *heldReceiver) release(n, status int) time.Time {
	ch := h.releaseChan(n)
	h.mu.Lock()
	h.statuses[n] = status
	h.mu.Unlock()
	at := time.Now()
	close(ch)
	return at
}

func (h *heldReceiver) count() int { return len(h.rr.requests()) }

// waitForRequests waits, bounded, until n requests have arrived.
func (h *heldReceiver) waitForRequests(t *testing.T, n int, bound time.Duration) {
	t.Helper()
	waitWithin(t, h.rr.changed, bound, fmt.Sprintf("%d receiver requests", n), func() bool { return h.count() >= n })
}

// waitForCompletion waits, bounded, until request n has stopped waiting, and returns how it ended.
func (h *heldReceiver) waitForCompletion(t *testing.T, n int, bound time.Duration) string {
	t.Helper()
	var how string
	waitWithin(t, h.changed, bound, fmt.Sprintf("receiver request %d completion", n), func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		how = h.ended[n]
		return how != ""
	})
	return how
}

// ---------------------------------------------------------------------------
// Datastore checks.
// ---------------------------------------------------------------------------

func sessionCount(ctx context.Context, t *testing.T, sqlDB *sql.DB, appName string) int {
	t.Helper()
	var n int
	if err := sqlDB.QueryRowContext(ctx,
		"SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", appName).Scan(&n); err != nil {
		t.Fatalf("count sessions of %s: %v", appName, err)
	}
	return n
}

// pollWithin re-evaluates cond every 10 ms until it holds, failing the test if bound passes first.
func pollWithin(t *testing.T, bound time.Duration, what string, cond func(ctx context.Context) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !cond(ctx) {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: not reached within %s", what, bound)
		case <-tick.C:
		}
	}
}

// timestampNotBefore reports, on the Datastore, whether timestamp a is at or after timestamp b.
func timestampNotBefore(ctx context.Context, t *testing.T, sqlDB *sql.DB, a, b string) bool {
	t.Helper()
	var ok bool
	if err := sqlDB.QueryRowContext(ctx, "SELECT $1::timestamptz >= $2::timestamptz", a, b).Scan(&ok); err != nil {
		t.Fatalf("compare timestamps: %v", err)
	}
	return ok
}

// leaseRemainder returns max(0, expiresAt - NOW()) on the Datastore clock, in one statement.
func leaseRemainder(ctx context.Context, t *testing.T, sqlDB *sql.DB, expiresAt string) time.Duration {
	t.Helper()
	var secs float64
	if err := sqlDB.QueryRowContext(ctx,
		"SELECT EXTRACT(EPOCH FROM GREATEST($1::timestamptz - NOW(), interval '0'))::float8", expiresAt).Scan(&secs); err != nil {
		t.Fatalf("compute the Lease remainder: %v", err)
	}
	return time.Duration(secs * float64(time.Second))
}

// readTaskWithin polls the Task row until cond holds, bounded.
func readTaskWithin(t *testing.T, sqlDB *sql.DB, id string, bound time.Duration, what string, cond func(taskRow) bool) taskRow {
	t.Helper()
	var row taskRow
	pollWithin(t, bound, what, func(ctx context.Context) bool {
		row = readTask(ctx, t, sqlDB, id)
		return cond(row)
	})
	return row
}

// ---------------------------------------------------------------------------
// Shared exit assertions (contract §4).
// ---------------------------------------------------------------------------

// assertCleanExit requires exit status 0 (not a signal), the clean stop entries in order, no
// deadline entry and an empty stderr.
func assertCleanExit(t *testing.T, p *workerProcess) {
	t.Helper()
	<-p.exited
	if !p.state.Exited() || p.state.ExitCode() != 0 {
		t.Fatalf("cronos ended with %v, want exit status 0; stdout:\n%s\nstderr:\n%s", p.state, p.stdoutText(), p.stderr.String())
	}
	observed, stopped, exiting := p.logIndex(msgStopObserved), p.logIndex(msgLoopStopped), p.logIndex(msgShutdownExiting)
	if observed < 0 || stopped <= observed || exiting <= stopped {
		t.Errorf("stdout entries %q, %q, %q at %d, %d, %d, want all present in that order:\n%s",
			msgStopObserved, msgLoopStopped, msgShutdownExiting, observed, stopped, exiting, p.stdoutText())
	}
	if p.hasLog(msgDeadlineExceeded) {
		t.Errorf("stdout has %q on a clean exit:\n%s", msgDeadlineExceeded, p.stdoutText())
	}
	if s := p.stderr.String(); s != "" {
		t.Errorf("stderr = %q, want empty", s)
	}
}

// assertForcedExit requires exit status 1 (not a signal) between 3 and 5 s after firstSignalAt,
// the forced stop entries in order with no clean-exit entry, and the deadline error on stderr.
func assertForcedExit(t *testing.T, p *workerProcess, firstSignalAt time.Time) {
	t.Helper()
	<-p.exited
	if !p.state.Exited() || p.state.ExitCode() != 1 {
		t.Fatalf("cronos ended with %v, want exit status 1; stdout:\n%s\nstderr:\n%s", p.state, p.stdoutText(), p.stderr.String())
	}
	if span := p.exitAt.Sub(firstSignalAt); span < forcedExitMin || span > forcedExitMax {
		t.Errorf("exit %s after the first signal, want between %s and %s", span, forcedExitMin, forcedExitMax)
	}
	observed, deadline, stopped := p.logIndex(msgStopObserved), p.logIndex(msgDeadlineExceeded), p.logIndex(msgLoopStopped)
	if observed < 0 || deadline <= observed || stopped <= deadline {
		t.Errorf("stdout entries %q, %q, %q at %d, %d, %d, want all present in that order:\n%s",
			msgStopObserved, msgDeadlineExceeded, msgLoopStopped, observed, deadline, stopped, p.stdoutText())
	} else if level := p.logs()[deadline].level; level != "ERROR" {
		t.Errorf("%q at level %q, want ERROR", msgDeadlineExceeded, level)
	}
	if p.hasLog(msgShutdownExiting) {
		t.Errorf("stdout has %q on a forced exit:\n%s", msgShutdownExiting, p.stdoutText())
	}
	if s := p.stderr.String(); !strings.Contains(s, forcedExitStderr) {
		t.Errorf("stderr = %q, want it to contain %q", s, forcedExitStderr)
	}
}

// assertExitWithin requires the process to have exited within 2 s of from (SC-001, SC-005).
func assertExitWithin(t *testing.T, p *workerProcess, from time.Time, what string) {
	t.Helper()
	<-p.exited
	if span := p.exitAt.Sub(from); span > exitAfterEventBound {
		t.Errorf("exit %s after %s, want at most %s", span, what, exitAfterEventBound)
	}
}

// assertNoSessions requires every session with appName to be gone within 2 s of the process's exit
// (plan R-d: PostgreSQL may lag removing a backend after the client disconnects).
func assertNoSessions(t *testing.T, sqlDB *sql.DB, p *workerProcess, appName string) {
	t.Helper()
	<-p.exited
	deadline := p.exitAt.Add(exitAfterEventBound)
	ctx := t.Context()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		n := sessionCount(ctx, t, sqlDB, appName)
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d sessions with application_name %s remain 2 s after exit, want 0", n, appName)
		}
		<-tick.C
	}
}

// assertSucceededWithBody requires the Task Succeeded with result_payload carrying status 200 and
// the receiver's body for request 1.
func assertSucceededWithBody(t *testing.T, row taskRow) {
	t.Helper()
	const n = 1
	if row.state != "Succeeded" || !row.resultPayload.Valid {
		t.Fatalf("Task %s is %q with result_payload %v, want Succeeded with a result", row.id, row.state, row.resultPayload)
	}
	var got resultPayload
	if err := json.Unmarshal([]byte(row.resultPayload.String), &got); err != nil {
		t.Fatalf("decode result_payload %q: %v", row.resultPayload.String, err)
	}
	if got.StatusCode == nil || *got.StatusCode != http.StatusOK || got.Body == nil || *got.Body != receiverBody(n) {
		t.Errorf("result_payload = %s, want status 200 and body %q", row.resultPayload.String, receiverBody(n))
	}
}

// ---------------------------------------------------------------------------
// Trials.
// ---------------------------------------------------------------------------

// trialNames names the shutdownTrials subtests, "trial 1" to "trial 10". Each trial starts from a
// fresh database ([ASSUMPTION] FRESH_DATABASE_PER_TRIAL), so trials share no rows, notifications or
// sessions. Callers stop at the first failed trial.
func trialNames() []string {
	names := make([]string, shutdownTrials)
	for i := range names {
		names[i] = fmt.Sprintf("trial %d", i+1)
	}
	return names
}

// shutdownTrial is one trial's fresh database and held receiver. Worker n connects with
// application_name <dbname>_worker<n>, unique per trial and per process.
type shutdownTrial struct {
	bin      string
	urls     listenerTestURLs
	sqlDB    *sql.DB
	dbName   string
	receiver *heldReceiver
}

// newShutdownTrial creates the trial's database first, so it is dropped last, then the receiver,
// so it closes after every Worker process started later has been killed and waited for.
func newShutdownTrial(t *testing.T, bin string) *shutdownTrial {
	t.Helper()
	urls, sqlDB := newClaimTestDatabase(t)
	return &shutdownTrial{
		bin: bin, urls: urls, sqlDB: sqlDB,
		dbName:   strings.TrimSuffix(urls.listenerApp, "_listen"),
		receiver: newHeldReceiver(t),
	}
}

func (s *shutdownTrial) appName(n int) string { return fmt.Sprintf("%s_worker%d", s.dbName, n) }

// startWorker starts Worker process n and waits for its "worker loop started".
func (s *shutdownTrial) startWorker(t *testing.T, n, shutdownTimeout, maxAttempts int) *workerProcess {
	t.Helper()
	env := workerEnv(withApplicationName(t, s.urls.pool, s.appName(n)), shutdownTimeout, maxAttempts)
	p := startWorkerProcess(t, s.bin, env)
	p.waitForLog(t, msgLoopStarted, processReadyBound)
	return p
}

// submit submits a one-Task Workflow whose Task posts to the receiver, and returns the Workflow's
// and the Task's ids. The submission sends task_eligible in the same transaction.
func (s *shutdownTrial) submit(t *testing.T, name string) (wfID, taskID string) {
	t.Helper()
	wfID, ids := submitMarked(t.Context(), t, s.sqlDB, s.receiver.url, []markedTask{{name: name}})
	return wfID, ids[name]
}

// startExecuting starts Worker 1, submits a one-Task Workflow and waits until the receiver holds
// its request.
func (s *shutdownTrial) startExecuting(t *testing.T, shutdownTimeout, maxAttempts int) (p *workerProcess, wfID, taskID string) {
	t.Helper()
	p = s.startWorker(t, 1, shutdownTimeout, maxAttempts)
	wfID, taskID = s.submit(t, "t1")
	s.receiver.waitForRequests(t, 1, processReadyBound)
	return p, wfID, taskID
}

func signalName(sig syscall.Signal) string {
	if sig == syscall.SIGINT {
		return "SIGINT"
	}
	return "SIGTERM"
}

// ---------------------------------------------------------------------------
// TC-148 (TC-I-011 → TC-30): an in-flight Task finishes and the Worker exits cleanly.
// ---------------------------------------------------------------------------

func TestShutdownProcess_TCI011_TC30_DrainsAndExitsCleanly(t *testing.T) {
	bin := buildCronos(t)
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(signalName(sig), func(t *testing.T) {
			for _, trial := range trialNames() {
				if !t.Run(trial, func(t *testing.T) {
					s := newShutdownTrial(t, bin)
					p, wfID, taskID := s.startExecuting(t, drainShutdownTimeout, 3)
					p.signal(t, sig)
					p.waitForLog(t, msgStopObserved, readinessBound)
					releasedAt := s.receiver.release(1, http.StatusOK)
					p.waitExit(t)

					assertCleanExit(t, p)
					assertExitWithin(t, p, releasedAt, "the webhook answer")
					assertSucceededWithBody(t, readTask(t.Context(), t, s.sqlDB, taskID))
					if got := readWorkflowStatus(t.Context(), t, s.sqlDB, wfID); got != "Succeeded" {
						t.Errorf("Workflow status %q, want Succeeded", got)
					}
					assertNoSessions(t, s.sqlDB, p, s.appName(1))
				}) {
					break
				}
			}
		})
	}
}

func TestShutdownProcess_DrainRenewsLease(t *testing.T) {
	bin := buildCronos(t)
	for _, trial := range trialNames() {
		if !t.Run(trial, func(t *testing.T) {
			s := newShutdownTrial(t, bin)
			p, _, taskID := s.startExecuting(t, drainShutdownTimeout, 3)
			p.signal(t, syscall.SIGTERM)
			p.waitForLog(t, msgStopObserved, readinessBound)
			atStop := readTask(t.Context(), t, s.sqlDB, taskID)
			if atStop.state != "Claimed" || !atStop.expires.Valid {
				t.Fatalf("Task at the observed stop is %q with expires_at %v, want Claimed with a Lease", atStop.state, atStop.expires)
			}
			readTaskWithin(t, s.sqlDB, taskID, heartbeatIntervalSecs*time.Second+2*time.Second, "expires_at advances during the drain",
				func(r taskRow) bool {
					return r.expires.Valid && r.expires.String != atStop.expires.String &&
						timestampNotBefore(t.Context(), t, s.sqlDB, r.expires.String, atStop.expires.String)
				})
			releasedAt := s.receiver.release(1, http.StatusOK)
			p.waitExit(t)

			assertCleanExit(t, p)
			assertExitWithin(t, p, releasedAt, "the webhook answer")
			assertSucceededWithBody(t, readTask(t.Context(), t, s.sqlDB, taskID))
			assertNoSessions(t, s.sqlDB, p, s.appName(1))
		}) {
			break
		}
	}
}

func TestShutdownProcess_DrainKeepsCommitPath(t *testing.T) {
	bin := buildCronos(t)
	for _, tc := range []struct {
		name        string
		maxAttempts int
	}{{"retry", 3}, {"terminal", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			for _, trial := range trialNames() {
				if !t.Run(trial, func(t *testing.T) {
					s := newShutdownTrial(t, bin)
					p, wfID, taskID := s.startExecuting(t, drainShutdownTimeout, tc.maxAttempts)
					p.signal(t, syscall.SIGTERM)
					p.waitForLog(t, msgStopObserved, readinessBound)
					releasedAt := s.receiver.release(1, http.StatusNotFound)
					p.waitExit(t)

					assertCleanExit(t, p)
					assertExitWithin(t, p, releasedAt, "the webhook answer")
					row := readTask(t.Context(), t, s.sqlDB, taskID)
					if tc.maxAttempts > 1 {
						if row.state != "Eligible" || row.leaseToken.Valid || row.workerID.Valid || !row.nextEligibleAt.Valid {
							t.Errorf("Task = %+v, want Eligible with NULL lease_token and worker_id and next_eligible_at set", row)
						}
					} else {
						if row.state != "Failed" {
							t.Errorf("Task state %q, want Failed", row.state)
						}
						if got := readWorkflowStatus(t.Context(), t, s.sqlDB, wfID); got != "Failed" {
							t.Errorf("Workflow status %q, want Failed", got)
						}
					}
					assertNoSessions(t, s.sqlDB, p, s.appName(1))
				}) {
					break
				}
			}
		})
	}
}

func TestShutdownProcess_IdleExitsCleanly(t *testing.T) {
	bin := buildCronos(t)
	for _, trial := range trialNames() {
		if !t.Run(trial, func(t *testing.T) {
			s := newShutdownTrial(t, bin)
			p := s.startWorker(t, 1, drainShutdownTimeout, 3)
			p.waitForLog(t, msgEstablished, readinessBound)
			signalledAt := p.signal(t, syscall.SIGTERM)
			p.waitExit(t)

			assertCleanExit(t, p)
			assertExitWithin(t, p, signalledAt, "the signal")
			assertNoSessions(t, s.sqlDB, p, s.appName(1))
		}) {
			break
		}
	}
}

func TestShutdownProcess_NoSessionsAfterExit(t *testing.T) {
	bin := buildCronos(t)
	for _, drain := range []bool{true, false} {
		t.Run(map[bool]string{true: "drain", false: "idle"}[drain], func(t *testing.T) {
			for _, trial := range trialNames() {
				if !t.Run(trial, func(t *testing.T) {
					s := newShutdownTrial(t, bin)
					p := s.startWorker(t, 1, drainShutdownTimeout, 3)
					p.waitForLog(t, msgEstablished, readinessBound)
					if n := sessionCount(t.Context(), t, s.sqlDB, s.appName(1)); n < 2 {
						t.Fatalf("%d sessions with application_name %s after the listener was established, want at least 2",
							n, s.appName(1))
					}
					if drain {
						s.submit(t, "t1")
						s.receiver.waitForRequests(t, 1, processReadyBound)
					}
					p.signal(t, syscall.SIGTERM)
					if drain {
						p.waitForLog(t, msgStopObserved, readinessBound)
						s.receiver.release(1, http.StatusOK)
					}
					p.waitExit(t)

					assertCleanExit(t, p)
					assertNoSessions(t, s.sqlDB, p, s.appName(1))
				}) {
					break
				}
			}
		})
	}
}

func TestShutdownProcess_SecondSignalDuringCleanDrain(t *testing.T) {
	bin := buildCronos(t)
	for _, second := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(signalName(second), func(t *testing.T) {
			for _, trial := range trialNames() {
				if !t.Run(trial, func(t *testing.T) {
					s := newShutdownTrial(t, bin)
					p, _, taskID := s.startExecuting(t, drainShutdownTimeout, 3)
					p.signal(t, syscall.SIGTERM)
					p.waitForLog(t, msgStopObserved, readinessBound)
					p.signal(t, second)
					s.receiver.release(1, http.StatusOK)
					p.waitExit(t)

					assertCleanExit(t, p)
					assertSucceededWithBody(t, readTask(t.Context(), t, s.sqlDB, taskID))
					assertNoSessions(t, s.sqlDB, p, s.appName(1))
				}) {
					break
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TC-149 (TC-I-011 → TC-31): a Task outlasting the bound is abandoned, then reclaimed.
// ---------------------------------------------------------------------------

// forcedExitTrial runs phase 1 of TC-31: Worker 1 executes a Task whose request is never released,
// is signalled (and, with second set, signalled again after the observed stop), and must exit 1
// leaving the Task Claimed and unchanged. It returns the Task's id and the row after the exit.
func forcedExitTrial(t *testing.T, s *shutdownTrial, second syscall.Signal) (taskID string, abandoned taskRow) {
	t.Helper()
	p, _, taskID := s.startExecuting(t, forcedShutdownTimeout, 3)
	claimed := readTaskWithin(t, s.sqlDB, taskID, readinessBound, "Task Claimed", func(r taskRow) bool { return r.state == "Claimed" })
	firstAt := p.signal(t, syscall.SIGTERM)
	p.waitForLog(t, msgStopObserved, readinessBound)
	if second != 0 {
		p.signal(t, second)
	}
	p.waitExit(t)

	assertForcedExit(t, p, firstAt)
	if how := s.receiver.waitForCompletion(t, 1, readinessBound); how != receiverEndedCancelled {
		t.Errorf("receiver request 1 ended %q, want %q", how, receiverEndedCancelled)
	}
	assertNoSessions(t, s.sqlDB, p, s.appName(1))
	abandoned = readTask(t.Context(), t, s.sqlDB, taskID)
	if abandoned.state != "Claimed" || abandoned.leaseToken != claimed.leaseToken || abandoned.workerID != claimed.workerID ||
		abandoned.attemptCount != claimed.attemptCount || abandoned.resultPayload.Valid || !abandoned.expires.Valid {
		t.Fatalf("abandoned Task = %+v, want Claimed with the claim's lease_token, worker_id and attempt_count and no result (claimed %+v)",
			abandoned, claimed)
	}
	if !timestampNotBefore(t.Context(), t, s.sqlDB, abandoned.expires.String, claimed.expires.String) {
		t.Errorf("abandoned expires_at %s is before the claim's %s", abandoned.expires.String, claimed.expires.String)
	}
	return taskID, abandoned
}

func TestShutdownProcess_TCI011_TC31_ForcedExitAndReclaim(t *testing.T) {
	bin := buildCronos(t)
	for _, trial := range trialNames() {
		if !t.Run(trial, func(t *testing.T) {
			s := newShutdownTrial(t, bin)
			taskID, abandoned := forcedExitTrial(t, s, 0)
			abandonedExpiresAt := abandoned.expires.String

			// Phase 2 (plan D-5, [ASSUMPTION] RECLAIM_BOUND_FROM_WORKER2_START): the remainder is taken
			// on the Datastore clock once Worker 2 is up, so its start-up is outside the bound.
			p2 := s.startWorker(t, 2, forcedShutdownTimeout, 3)
			remainder := leaseRemainder(t.Context(), t, s.sqlDB, abandonedExpiresAt)
			bound := remainder + reaperIntervalSeconds*time.Second + 2*time.Second
			readTaskWithin(t, s.sqlDB, taskID, bound, "Task reclaimed by Worker 2", func(r taskRow) bool {
				return r.state == "Claimed" && r.workerID.Valid && r.workerID != abandoned.workerID &&
					r.attemptCount == abandoned.attemptCount+1
			})
			s.receiver.waitForRequests(t, 2, readinessBound)
			s.receiver.release(2, http.StatusOK)
			readTaskWithin(t, s.sqlDB, taskID, readinessBound, "reclaimed Task Succeeded",
				func(r taskRow) bool { return r.state == "Succeeded" })

			p2.signal(t, syscall.SIGTERM)
			p2.waitExit(t)
			assertCleanExit(t, p2)
			assertNoSessions(t, s.sqlDB, p2, s.appName(2))
		}) {
			break
		}
	}
}

func TestShutdownProcess_SecondSignalDuringForcedDrain(t *testing.T) {
	bin := buildCronos(t)
	for _, second := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(signalName(second), func(t *testing.T) {
			for _, trial := range trialNames() {
				if !t.Run(trial, func(t *testing.T) {
					forcedExitTrial(t, newShutdownTrial(t, bin), second)
				}) {
					break
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TC-150: no claim after the stop is observed.
// ---------------------------------------------------------------------------

func TestShutdownProcess_NoClaimAfterStopObserved(t *testing.T) {
	bin := buildCronos(t)
	for _, trial := range trialNames() {
		if !t.Run(trial, func(t *testing.T) {
			s := newShutdownTrial(t, bin)
			p, _, w1Task := s.startExecuting(t, drainShutdownTimeout, 3)
			p.signal(t, syscall.SIGTERM)
			p.waitForLog(t, msgStopObserved, readinessBound)
			_, w2Task := s.submit(t, "t2")
			s.receiver.release(1, http.StatusOK)
			p.waitExit(t)

			assertCleanExit(t, p)
			assertNoSessions(t, s.sqlDB, p, s.appName(1))
			assertSucceededWithBody(t, readTask(t.Context(), t, s.sqlDB, w1Task))
			if row := readTask(t.Context(), t, s.sqlDB, w2Task); row.state != "Eligible" || row.attemptCount != 0 || row.workerID.Valid {
				t.Errorf("W2's Task = %+v, want Eligible with attempt_count 0 and NULL worker_id", row)
			}
			if n := s.receiver.count(); n != 1 {
				t.Errorf("receiver got %d requests, want exactly 1", n)
			}
		}) {
			break
		}
	}
}
