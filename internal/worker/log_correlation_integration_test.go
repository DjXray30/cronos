//go:build integration

package worker

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"cronos/internal/api"
	"cronos/internal/config"
	"cronos/internal/db"
	"cronos/internal/logging"
	"cronos/internal/tracing"
	"cronos/internal/workflow"
)

// ---------------------------------------------------------------------------
// TC-166: one API server and one Worker Daemon on a real Datastore share one logger and one SDK
// TracerProvider. Two Workflows run one after the other; W1's Task fails attempt 1 with a single
// HTTP 400 and succeeds on attempt 2. FR-016: (a) filtering on W1's trace ID returns exactly W1's
// Worker entries, each matched to its recorded span; (b) W1's submission span link finds W1's
// request entries. No step sleeps or waits out a backoff or sweep.
// ---------------------------------------------------------------------------

// logCorrelationBound bounds each wait on Datastore state; it is a margin, not a criterion.
const logCorrelationBound = 20 * time.Second

// syncBuffer is the shared, waitable log sink: Write and Bytes hold one mutex, and every Write
// signals changed.
type syncBuffer struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	changed *broadcast
}

func newSyncBuffer() *syncBuffer { return &syncBuffer{changed: newBroadcast()} }

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	n, err := b.buf.Write(p)
	b.mu.Unlock()
	b.changed.notify()
	return n, err //nolint:wrapcheck // test helper
}

func (b *syncBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

// hasMessage reports whether a complete line whose msg equals msg has been written.
func (b *syncBuffer) hasMessage(msg string) bool {
	data := b.Bytes()
	end := bytes.LastIndexByte(data, '\n')
	if end < 0 {
		return false
	}
	for line := range strings.SplitSeq(string(data[:end]), "\n") {
		var e struct {
			Msg string `json:"msg"`
		}
		if json.Unmarshal([]byte(line), &e) == nil && e.Msg == msg {
			return true
		}
	}
	return false
}

// waitForMessage blocks until a complete line with msg is written, failing the test at bound.
func (b *syncBuffer) waitForMessage(t *testing.T, bound time.Duration, msg string) {
	t.Helper()
	waitWithin(t, b.changed, bound, fmt.Sprintf("log entry %q", msg), func() bool { return b.hasMessage(msg) })
}

// serveLoggedAPI serves the real submission chain on 127.0.0.1:0 with logger and tracer. stop
// cancels serving and waits for Serve to return; it is idempotent and also runs at cleanup.
func serveLoggedAPI(t *testing.T, submitter api.WorkflowSubmitter, tracer trace.Tracer, logger *slog.Logger) (base string, stop func()) {
	t.Helper()
	srv := api.NewServer("127.0.0.1:0", time.Second, logger, tracer)
	srv.Handle(api.SubmitWorkflowRoute, api.NewWorkflowHandler(api.TraceSubmissions(submitter, tracer), logger))
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ctx, ln) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-served; err != nil {
				t.Errorf("api Serve: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return "http://" + ln.Addr().String(), stop
}

// newLoggedDaemon is a production Daemon on the test database, like newClaimDaemonOn, but its one
// Init takes the shared logger and tracer. The fixture's logs field is unused.
func newLoggedDaemon(t *testing.T, urls listenerTestURLs, sqlDB *sql.DB, logger *slog.Logger, tracer trace.Tracer) *claimDaemonIntegration {
	t.Helper()
	pools, err := db.Open(t.Context(), &config.Config{DatabaseURL: urls.pool, DBMaxOpenConns: 2})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if cerr := pools.Close(); cerr != nil {
			t.Errorf("close pools: %v", cerr)
		}
	})
	f := &claimDaemonIntegration{d: New(), ticker: newFakeTicker(), urls: urls, sqlDB: sqlDB}
	f.d.newSweepTicker = f.ticker.factory()
	f.d.newDrainTimer = newFakeDrainTimer().factory()
	cfg := validConfig()
	cfg.DatabaseURL = urls.listen
	cfg.LeaseTTLSeconds = 30
	cfg.MaxTaskAttempts = 3
	if err := f.d.Init(cfg, pools, logger, tracer); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return f
}

// failFirstFor answers HTTP 400 to the first request whose marker is marker, and 200 otherwise.
func failFirstFor(marker string) *recordingReceiver {
	var (
		mu   sync.Mutex
		seen = map[string]int{}
	)
	var rr *recordingReceiver
	rr = newRecordingReceiver(func(n int, _ *http.Request) (int, string) {
		var body map[string]string
		_ = json.Unmarshal(rr.requests()[n-1].body, &body) // ServeHTTP has already read the body
		mu.Lock()
		seen[body["s21"]]++
		first := seen[body["s21"]] == 1
		mu.Unlock()
		if body["s21"] == marker && first {
			return http.StatusBadRequest, "no"
		}
		return http.StatusOK, "ok"
	})
	return rr
}

// logLine is one parsed sink line.
type logLine map[string]any

func (l logLine) str(k string) string {
	s, _ := l[k].(string)
	return s
}

// num returns a JSON number attribute as an int, or -1.
func (l logLine) num(k string) int {
	f, ok := l[k].(float64)
	if !ok {
		return -1
	}
	return int(f)
}

func parseSink(t *testing.T, data []byte) []logLine {
	t.Helper()
	var out []logLine
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var l logLine
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatalf("sink line is not JSON: %q: %v", line, err)
		}
		out = append(out, l)
	}
	return out
}

// workerSpans returns the ended spans named name for taskID, sorted by cronos.attempt.
func workerSpans(ended []sdktrace.ReadOnlySpan, name, taskID string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range ended {
		if s.Name() == name && strAttr(s, string(tracing.KeyTaskID)) == taskID {
			out = append(out, s)
		}
	}
	slices.SortFunc(out, func(a, b sdktrace.ReadOnlySpan) int {
		return strings.Compare(strAttr(a, string(tracing.KeyAttempt)), strAttr(b, string(tracing.KeyAttempt)))
	})
	return out
}

// submissionLink returns the request span context linked from wfID's creating submission span.
func submissionLink(t *testing.T, ended []sdktrace.ReadOnlySpan, wfID string) trace.SpanContext {
	t.Helper()
	for _, s := range ended {
		if s.Name() == tracing.SpanWorkflowSubmission && strAttr(s, string(tracing.KeyWorkflowID)) == wfID {
			if len(s.Links()) != 1 {
				t.Fatalf("submission span of %s has %d links, want 1", wfID, len(s.Links()))
			}
			return s.Links()[0].SpanContext
		}
	}
	t.Fatalf("no submission span for %s", wfID)
	return trace.SpanContext{}
}

// taskStateIs reports whether Task id has state and attempt_count.
func taskStateIs(ctx context.Context, t *testing.T, sqlDB *sql.DB, id, state string, attempts int) bool {
	t.Helper()
	var gotState string
	var gotAttempts int
	if err := sqlDB.QueryRowContext(ctx, "SELECT state, attempt_count FROM tasks WHERE id = $1", id).Scan(&gotState, &gotAttempts); err != nil {
		t.Fatalf("read Task %s: %v", id, err)
	}
	return gotState == state && gotAttempts == attempts
}

// submitOne submits a one-Task Workflow whose webhook body carries marker, requiring 201.
func submitOne(t *testing.T, base, receiverURL, marker string) (wfID, taskID string) {
	t.Helper()
	status, resp := postWorkflow(t, http.DefaultClient, base, receiverURL, []markedTask{{name: marker}})
	if status != http.StatusCreated || len(resp.Tasks) != 1 {
		t.Fatalf("submission of %s: status %d, %d Tasks", marker, status, len(resp.Tasks))
	}
	return resp.ID, resp.Tasks[0].ID
}

func TestLogCorrelationIntegration(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)
	ctx := t.Context()

	rec := tracetest.NewSpanRecorder()
	tp := tracing.NewTracerProvider("cronos-tc166", "worker", sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.WithoutCancel(ctx)) })
	tracer := tp.Tracer(tracing.ScopeName)
	sink := newSyncBuffer()
	logger, err := logging.New(sink, "debug", "json")
	if err != nil {
		t.Fatal(err)
	}
	receiverURL := startReceiver(t, failFirstFor("W1"))

	// Step 2: the Worker is listening before anything is submitted.
	f := newLoggedDaemon(t, urls, sqlDB, logger, tracer)
	stopDaemon := f.start(t)
	sink.waitForMessage(t, readinessBound, msgEstablished)
	base, stopAPI := serveLoggedAPI(t, workflow.NewService(sqlDB), tracer, logger)

	// Steps 3-4: W1's attempt 1 gets a 400 and commits a retry; make attempt 2 due and wake.
	w1, t1 := submitOne(t, base, receiverURL, "W1")
	pollWithin(t, logCorrelationBound, "W1's Task Eligible after attempt 1", func(ctx context.Context) bool {
		return taskStateIs(ctx, t, sqlDB, t1, "Eligible", 1)
	})
	if _, err := sqlDB.ExecContext(ctx, "UPDATE tasks SET next_eligible_at = NOW() WHERE id = $1", t1); err != nil {
		t.Fatalf("make W1's Task due: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, "SELECT pg_notify('task_eligible', $1)", t1); err != nil {
		t.Fatalf("wake the Daemon: %v", err)
	}

	// Step 5: W2 only after W1 is terminal, so at most one notification is ever pending.
	pollWithin(t, logCorrelationBound, "W1 Succeeded", func(ctx context.Context) bool {
		return workflowStatusIs(ctx, t, f, w1, "Succeeded")
	})
	w2, t2 := submitOne(t, base, receiverURL, "W2")
	pollWithin(t, logCorrelationBound, "W2 Succeeded", func(ctx context.Context) bool {
		return workflowStatusIs(ctx, t, f, w2, "Succeeded")
	})

	// Step 6: no writer is active once both have stopped.
	stopAPI()
	stopDaemon()
	lines := parseSink(t, sink.Bytes())
	ended := rec.Ended()

	// (a) The Workflow trace.
	w1Trace := strings.ReplaceAll(w1, "-", "")
	var inW1 []logLine
	for _, l := range lines {
		if l.str("trace_id") == w1Trace {
			inW1 = append(inW1, l)
		}
	}
	for _, l := range inW1 {
		if l.str("workflow_id") == w2 || l.str("task_id") == t2 {
			t.Errorf("W1 trace filter returned a W2 entry: %v", l)
		}
	}
	assertClaimEntries(t, inW1, ended, t1)
	assertMatched(t, inW1, ended, msgTaskExecutionFailed, tracing.SpanWebhookExecution, t1, 1)
	assertMatched(t, inW1, ended, msgTaskExecuted, tracing.SpanWebhookExecution, t1, 2)
	assertMatched(t, inW1, ended, msgTaskCommit, tracing.SpanTaskCommit, t1, 1)
	assertMatched(t, inW1, ended, msgTaskCommit, tracing.SpanTaskCommit, t1, 2)

	// (b) The request trace, and the uncorrelated controls.
	assertRequestEntries(t, lines, ended, w1, w2)
	assertUnclaimedUncorrelated(t, lines)
}

// assertClaimEntries requires exactly two claimed claim-attempt entries for taskID, whose span IDs
// are those of its two claimed task claim spans, in attempt order.
func assertClaimEntries(t *testing.T, inTrace []logLine, ended []sdktrace.ReadOnlySpan, taskID string) {
	t.Helper()
	var entries []logLine
	for _, l := range inTrace {
		if l.str("msg") == msgClaimAttempt && l.str("outcome") == string(claimOutcomeClaimed) && l.str("task_id") == taskID {
			entries = append(entries, l)
		}
	}
	var spans []sdktrace.ReadOnlySpan
	for _, s := range workerSpans(ended, tracing.SpanTaskClaim, taskID) {
		if strAttr(s, string(tracing.KeyOutcome)) == string(claimOutcomeClaimed) {
			spans = append(spans, s)
		}
	}
	if len(entries) != 2 || len(spans) != 2 {
		t.Fatalf("%d claimed entries and %d claimed spans for %s, want 2 and 2", len(entries), len(spans), taskID)
	}
	for i, s := range spans {
		if want := strconv.Itoa(i + 1); strAttr(s, string(tracing.KeyAttempt)) != want {
			t.Errorf("claim span %d attempt = %s, want %s", i, strAttr(s, string(tracing.KeyAttempt)), want)
		}
		if entries[i].str("span_id") != s.SpanContext().SpanID().String() {
			t.Errorf("claim entry %d span_id = %s, want claim span %s", i, entries[i].str("span_id"), s.SpanContext().SpanID())
		}
	}
}

// assertMatched requires exactly one msg entry for taskID at attempt, carrying the span_id of the
// span named name with the same cronos.task_id and cronos.attempt.
func assertMatched(t *testing.T, inTrace []logLine, ended []sdktrace.ReadOnlySpan, msg, name, taskID string, attempt int) {
	t.Helper()
	var entries []logLine
	for _, l := range inTrace {
		if l.str("msg") == msg && l.str("task_id") == taskID && l.num("attempt_count") == attempt {
			entries = append(entries, l)
		}
	}
	var span sdktrace.ReadOnlySpan
	for _, s := range workerSpans(ended, name, taskID) {
		if strAttr(s, string(tracing.KeyAttempt)) == strconv.Itoa(attempt) {
			span = s
		}
	}
	if len(entries) != 1 || span == nil {
		t.Fatalf("%q attempt %d: %d entries, span found %v", msg, attempt, len(entries), span != nil)
	}
	if entries[0].str("span_id") != span.SpanContext().SpanID().String() {
		t.Errorf("%q attempt %d span_id = %s, want %q span %s", msg, attempt, entries[0].str("span_id"), name, span.SpanContext().SpanID())
	}
}

// assertRequestEntries requires each submission's link to find exactly its own request's
// request started and request completed entries, so W2's never carry W1's request span.
func assertRequestEntries(t *testing.T, lines []logLine, ended []sdktrace.ReadOnlySpan, w1, w2 string) {
	t.Helper()
	link, link2 := submissionLink(t, ended, w1), submissionLink(t, ended, w2)
	if link.SpanID() == link2.SpanID() {
		t.Fatal("W1 and W2 requests share a span ID")
	}
	for _, l := range []trace.SpanContext{link, link2} {
		got := map[string]int{}
		for _, e := range lines {
			if e.str("trace_id") == l.TraceID().String() && e.str("span_id") == l.SpanID().String() {
				got[e.str("msg")]++
			}
		}
		if got["request started"] != 1 || got["request completed"] != 1 || len(got) != 2 {
			t.Errorf("entries by link %s = %v, want one request started and one request completed", l.SpanID(), got)
		}
	}
}

// assertUnclaimedUncorrelated requires every unclaimed claim attempt to carry neither field (FR-007b).
func assertUnclaimedUncorrelated(t *testing.T, lines []logLine) {
	t.Helper()
	for _, l := range lines {
		if l.str("msg") != msgClaimAttempt || l.str("outcome") != string(claimOutcomeNone) {
			continue
		}
		if _, ok := l["trace_id"]; ok {
			t.Errorf("unclaimed attempt carries trace_id: %v", l)
		}
		if _, ok := l["span_id"]; ok {
			t.Errorf("unclaimed attempt carries span_id: %v", l)
		}
	}
}
