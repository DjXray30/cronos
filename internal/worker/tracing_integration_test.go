//go:build integration

package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"cronos/internal/api"
	"cronos/internal/tracing"
	"cronos/internal/uuid"
	"cronos/internal/workflow"
)

// ---------------------------------------------------------------------------
// TC-158: the API and two in-process Daemons on one real Datastore record one trace per Workflow.
// TC-159 (latency half): p95 submission latency through the real chain with tracing on.
// ---------------------------------------------------------------------------

// traceShapeBound bounds every wait in TC-158; it is a margin, not a success criterion.
const traceShapeBound = 20 * time.Second

// renewedSignal is a span processor that closes ch, once, when a "lease renewal" span with outcome
// renewed ends for the target Task. OnEnd never blocks: no send, and no lock is held across a
// channel operation, so span.End never waits on the test.
type renewedSignal struct {
	mu      sync.Mutex
	target  string
	renewed map[string]bool
	once    sync.Once
	ch      chan struct{}
}

func newRenewedSignal() *renewedSignal {
	return &renewedSignal{renewed: map[string]bool{}, ch: make(chan struct{})}
}

func (r *renewedSignal) OnStart(context.Context, sdktrace.ReadWriteSpan) {}
func (r *renewedSignal) Shutdown(context.Context) error                  { return nil }
func (r *renewedSignal) ForceFlush(context.Context) error                { return nil }

func (r *renewedSignal) OnEnd(s sdktrace.ReadOnlySpan) {
	if s.Name() != tracing.SpanLeaseRenewal {
		return
	}
	var taskID, outcome string
	for _, kv := range s.Attributes() {
		switch kv.Key {
		case tracing.KeyTaskID:
			taskID = kv.Value.AsString()
		case tracing.KeyOutcome:
			outcome = kv.Value.AsString()
		}
	}
	if outcome != string(renewalRenewed) {
		return
	}
	r.mu.Lock()
	r.renewed[taskID] = true
	hit := taskID == r.target
	r.mu.Unlock()
	if hit {
		r.once.Do(func() { close(r.ch) })
	}
}

// setTarget names the Task to watch, firing at once if it has already renewed.
func (r *renewedSignal) setTarget(taskID string) {
	r.mu.Lock()
	r.target = taskID
	hit := r.renewed[taskID]
	r.mu.Unlock()
	if hit {
		r.once.Do(func() { close(r.ch) })
	}
}

// renewalCounter counts renewWithinBound calls per task_id, read from the active renewal span.
type renewalCounter struct {
	t      *testing.T
	mu     sync.Mutex
	counts map[string]int
}

func (c *renewalCounter) wrap(orig func(context.Context, time.Duration) (context.Context, context.CancelFunc)) func(context.Context, time.Duration) (context.Context, context.CancelFunc) {
	return func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
		taskID := ""
		if ro, ok := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan); ok {
			for _, kv := range ro.Attributes() {
				if kv.Key == tracing.KeyTaskID {
					taskID = kv.Value.AsString()
				}
			}
		}
		c.mu.Lock()
		if taskID == "" {
			c.t.Errorf("renewal bound entered without an active renewal span carrying cronos.task_id")
		}
		c.counts[taskID]++
		c.mu.Unlock()
		return orig(ctx, bound)
	}
}

func (c *renewalCounter) snapshot() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.counts)
}

// serveTracedAPI serves the real submission chain on 127.0.0.1:0 with tracer, until the test ends.
func serveTracedAPI(t *testing.T, submitter api.WorkflowSubmitter, tracer trace.Tracer) string {
	t.Helper()
	srv := api.NewServer("127.0.0.1:0", time.Second, slog.New(slog.DiscardHandler), tracer)
	srv.Handle(api.SubmitWorkflowRoute, api.NewWorkflowHandler(api.TraceSubmissions(submitter, tracer), slog.New(slog.DiscardHandler)))
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("api Serve: %v", err)
		}
	})
	return "http://" + ln.Addr().String()
}

// submissionResponse is the part of the 201 body the tests read.
type submissionResponse struct {
	ID    string `json:"id"`
	Tasks []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"tasks"`
}

// postWorkflow submits a Workflow whose Tasks post to receiverURL, and returns the status and body.
func postWorkflow(t *testing.T, client *http.Client, base, receiverURL string, tasks []markedTask) (int, submissionResponse) {
	t.Helper()
	type taskDef struct {
		ID            string        `json:"id"`
		Payload       markedWebhook `json:"payload"`
		Prerequisites []string      `json:"prerequisites,omitempty"`
	}
	var body struct {
		Tasks []taskDef `json:"tasks"`
	}
	for _, mt := range tasks {
		body.Tasks = append(body.Tasks, taskDef{ID: mt.name, Prerequisites: mt.prereqs, Payload: markedWebhook{
			URL: receiverURL + "/hook", Method: http.MethodPost, Body: map[string]string{"s21": mt.name},
		}})
	}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/api/v1/workflows", strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Idempotency-Key", uuid.NewV4())
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/workflows: %v", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	var out submissionResponse
	if resp.StatusCode == http.StatusCreated {
		if err := json.Unmarshal(data, &out); err != nil {
			t.Fatalf("decode response %q: %v", data, err)
		}
	}
	return resp.StatusCode, out
}

// workflowStatusIs reports whether the Workflow row has status.
func workflowStatusIs(ctx context.Context, t *testing.T, f *claimDaemonIntegration, wfID, status string) bool {
	t.Helper()
	var got string
	if err := f.sqlDB.QueryRowContext(ctx, "SELECT status FROM workflows WHERE id = $1", wfID).Scan(&got); err != nil {
		t.Fatalf("read Workflow status: %v", err)
	}
	return got == status
}

func strAttr(s sdktrace.ReadOnlySpan, k string) string {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == k {
			return kv.Value.String()
		}
	}
	return ""
}

func resourceRole(s sdktrace.ReadOnlySpan) string {
	for _, kv := range s.Resource().Attributes() {
		if kv.Key == tracing.KeyRole {
			return kv.Value.AsString()
		}
	}
	return ""
}

// newTraceShapeReceiver answers TC-158's webhooks: A is held until a renewed renewal span for A
// has ended; the first of B and C is held until the second has arrived, which proves two Workers
// ran them at once.
func newTraceShapeReceiver(signal *renewedSignal) *recordingReceiver {
	var (
		mu        sync.Mutex
		bcArrived int
	)
	bothArrived := make(chan struct{})
	var rr *recordingReceiver
	rr = newRecordingReceiver(func(n int, r *http.Request) (int, string) {
		var body map[string]string
		_ = json.Unmarshal(rr.requests()[n-1].body, &body) // ServeHTTP has already read the body
		var wait <-chan struct{}
		switch body["s21"] {
		case "A":
			wait = signal.ch
		default:
			mu.Lock()
			bcArrived++
			if bcArrived == 2 {
				close(bothArrived)
			}
			mu.Unlock()
			wait = bothArrived
		}
		select {
		case <-wait:
			return http.StatusOK, "ok"
		case <-r.Context().Done():
			return http.StatusServiceUnavailable, ""
		}
	})
	return rr
}

// assertWorkflowRoot requires the Workflow trace (ID = wfID) to have exactly one root, the creating
// submission from cronos.role=api, linked to the request span in its own trace. It returns the
// spans in the Workflow trace.
func assertWorkflowRoot(t *testing.T, ended []sdktrace.ReadOnlySpan, wfID string) []sdktrace.ReadOnlySpan {
	t.Helper()
	wfHex := strings.ReplaceAll(wfID, "-", "")
	var inTrace []sdktrace.ReadOnlySpan
	var requestSpan sdktrace.ReadOnlySpan
	for _, s := range ended {
		if s.SpanKind() == trace.SpanKindServer {
			requestSpan = s
		}
		if s.SpanContext().TraceID().String() == wfHex {
			inTrace = append(inTrace, s)
		}
	}
	roots := slices.DeleteFunc(slices.Clone(inTrace), func(s sdktrace.ReadOnlySpan) bool { return s.Parent().IsValid() })
	if len(roots) != 1 || roots[0].Name() != tracing.SpanWorkflowSubmission || strAttr(roots[0], string(tracing.KeySubmissionResult)) != tracing.SubmissionCreated {
		t.Fatalf("Workflow trace roots = %d, want exactly the creating submission", len(roots))
	}
	if requestSpan == nil || requestSpan.SpanContext().TraceID().String() == wfHex {
		t.Fatal("no request span in its own trace")
	}
	if links := roots[0].Links(); len(links) != 1 || !links[0].SpanContext.Equal(requestSpan.SpanContext()) {
		t.Errorf("submission links = %v, want the request span", links)
	}
	if resourceRole(roots[0]) != "api" {
		t.Errorf("submission role = %q", resourceRole(roots[0]))
	}
	return inTrace
}

// assertWorkerSpansPerTask requires every Worker span in the trace to come from cronos.role=worker
// with one of identities (both appearing), and per Task one claim, execution, commit and DAG span
// and as many renewal spans as renewals counted at the seam (at least one for A).
func assertWorkerSpansPerTask(t *testing.T, inTrace []sdktrace.ReadOnlySpan, identities map[string]bool,
	taskIDs map[string]string, renewals map[string]int,
) {
	t.Helper()
	perTask := map[string]map[string]int{}
	seenIdentities := map[string]bool{}
	for _, s := range inTrace {
		if s.Name() == tracing.SpanWorkflowSubmission {
			continue
		}
		if resourceRole(s) != "worker" {
			t.Errorf("%q role = %q", s.Name(), resourceRole(s))
		}
		id := strAttr(s, string(tracing.KeyWorkerID))
		if !identities[id] {
			t.Errorf("%q cronos.worker_id = %q, want one of the Daemons", s.Name(), id)
		}
		seenIdentities[id] = true
		taskID := strAttr(s, string(tracing.KeyTaskID))
		if perTask[taskID] == nil {
			perTask[taskID] = map[string]int{}
		}
		perTask[taskID][s.Name()]++
	}
	if len(seenIdentities) != 2 {
		t.Errorf("Worker identities in the trace = %v, want both Daemons", seenIdentities)
	}
	for _, name := range []string{"A", "B", "C"} {
		got := perTask[taskIDs[name]]
		for _, span := range []string{tracing.SpanTaskClaim, tracing.SpanWebhookExecution, tracing.SpanTaskCommit, tracing.SpanDAGEvaluation} {
			if got[span] != 1 {
				t.Errorf("Task %s: %d %q spans, want 1", name, got[span], span)
			}
		}
		if got[tracing.SpanLeaseRenewal] != renewals[taskIDs[name]] {
			t.Errorf("Task %s: %d renewal spans, %d renewals counted at the seam", name, got[tracing.SpanLeaseRenewal], renewals[taskIDs[name]])
		}
	}
	if perTask[taskIDs["A"]][tracing.SpanLeaseRenewal] < 1 {
		t.Error("no renewal span for A")
	}
}

func TestTracingIntegration_WorkflowTraceShape(t *testing.T) {
	urls, sqlDB := newClaimTestDatabase(t)

	rec := tracetest.NewSpanRecorder()
	signal := newRenewedSignal()
	apiTP := tracing.NewTracerProvider("cronos-tc158", "api", sdktrace.WithSpanProcessor(rec))
	workerTP := tracing.NewTracerProvider("cronos-tc158", "worker",
		sdktrace.WithSpanProcessor(rec), sdktrace.WithSpanProcessor(signal))
	t.Cleanup(func() {
		_ = apiTP.Shutdown(context.Background())
		_ = workerTP.Shutdown(context.Background())
	})

	rr := newTraceShapeReceiver(signal)
	receiverURL := startReceiver(t, rr)

	counter := &renewalCounter{t: t, counts: map[string]int{}}
	daemons := make([]*claimDaemonIntegration, 2)
	for i := range daemons {
		f := newClaimDaemonOn(t, urls, sqlDB)
		f.d.tracer = workerTP.Tracer(tracing.ScopeName)
		f.d.cfg.HeartbeatIntervalSeconds = 1
		f.d.cfg.LeaseTTLSeconds = 3
		f.d.withRenewalBound = counter.wrap(f.d.withRenewalBound)
		daemons[i] = f
	}
	stops := make([]func(), len(daemons))
	for i, f := range daemons {
		stops[i] = f.start(t)
		f.logs.waitForMessageCountWithin(t, msgEstablished, 1, readinessBound)
	}

	base := serveTracedAPI(t, workflow.NewService(sqlDB), apiTP.Tracer(tracing.ScopeName))
	status, resp := postWorkflow(t, http.DefaultClient, base, receiverURL,
		[]markedTask{{name: "A"}, {name: "B", prereqs: []string{"A"}}, {name: "C", prereqs: []string{"A"}}})
	if status != http.StatusCreated {
		t.Fatalf("submission status = %d", status)
	}
	taskIDs := map[string]string{}
	for _, tk := range resp.Tasks {
		taskIDs[tk.Name] = tk.ID
	}
	signal.setTarget(taskIDs["A"])

	pollWithin(t, traceShapeBound, "Workflow Succeeded", func(ctx context.Context) bool {
		return workflowStatusIs(ctx, t, daemons[0], resp.ID, "Succeeded")
	})
	for _, stop := range stops {
		stop()
	}

	identities := map[string]bool{daemons[0].d.workerIdentity: true, daemons[1].d.workerIdentity: true}
	inTrace := assertWorkflowRoot(t, rec.Ended(), resp.ID)
	assertWorkerSpansPerTask(t, inTrace, identities, taskIDs, counter.snapshot())
}

func TestTracingIntegration_SubmissionLatency(t *testing.T) {
	const (
		warmUp   = 10
		measured = 200
		p95Index = 189 // ceil(0.95 * 200) - 1
		p95Bound = 200 * time.Millisecond
	)
	_, sqlDB := newClaimTestDatabase(t)
	closed := func() string {
		var lc net.ListenConfig
		ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		return "http://" + addr
	}()
	for _, tc := range []struct{ name, endpoint string }{{"unreachable", closed}, {"export_off", ""}} {
		t.Run(tc.name, func(t *testing.T) {
			provider, err := tracing.Start(t.Context(), tracing.Settings{Endpoint: tc.endpoint, ServiceName: "cronos-latency", Role: "api"})
			if err != nil {
				t.Fatal(err)
			}
			base := serveTracedAPI(t, workflow.NewService(sqlDB), provider.Tracer())
			t.Cleanup(func() { provider.Shutdown(context.Background()) })
			client := &http.Client{}
			t.Cleanup(client.CloseIdleConnections)
			tasks := []markedTask{{name: "A"}, {name: "B", prereqs: []string{"A"}}, {name: "C", prereqs: []string{"A"}}}

			durations := make([]time.Duration, 0, measured)
			for i := range warmUp + measured {
				start := time.Now()
				status, _ := postWorkflow(t, client, base, "http://receiver.invalid", tasks)
				elapsed := time.Since(start)
				if status != http.StatusCreated {
					t.Fatalf("submission %d status = %d", i, status)
				}
				if i >= warmUp {
					durations = append(durations, elapsed)
				}
			}
			slices.Sort(durations)
			if p95 := durations[p95Index]; p95 >= p95Bound {
				t.Errorf("p95 submission latency = %v, want < %v", p95, p95Bound)
			} else {
				t.Logf("p95 submission latency = %v (median %v)", p95, durations[len(durations)/2])
			}
		})
	}
}
