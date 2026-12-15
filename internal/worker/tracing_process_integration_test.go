//go:build integration

package worker

import (
	"context"
	"net"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"testing"

	"cronos/internal/tracing"
	"cronos/internal/tracing/tracingtest"
)

// ---------------------------------------------------------------------------
// TC-159 (process half) and TC-160 (process half): the built cronos binary with tracing configured
// from its environment. Every wait is on an event (a log line, an HTTP answer, a row, the exit);
// the collector's spans are read only after both processes have exited, by which time each
// process's shutdown flush has returned.
// ---------------------------------------------------------------------------

// otlpSpanKindServer is SPAN_KIND_SERVER in the OTLP protocol.
const otlpSpanKindServer = 2

// closedLocalEndpoint returns an http endpoint on 127.0.0.1 whose port nothing listens on.
func closedLocalEndpoint(t *testing.T) string {
	t.Helper()
	return "http://" + freeLocalAddr(t)
}

// freeLocalAddr returns "127.0.0.1:<port>" for a port that was free when the call returned.
func freeLocalAddr(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

// idleWorkerExitsCleanly starts an idle Worker process with the given OTLP endpoint, sends SIGTERM
// once its listener is established, and requires exit 0 within 2 s with an empty stderr (023/SC-005).
func idleWorkerExitsCleanly(t *testing.T, endpoint string) {
	t.Helper()
	bin := buildCronos(t)
	s := newShutdownTrial(t, bin)
	env := append(workerEnv(withApplicationName(t, s.urls.pool, s.appName(1)), drainShutdownTimeout, 3),
		"OTEL_EXPORTER_OTLP_ENDPOINT="+endpoint)
	p := startWorkerProcess(t, bin, env)
	p.waitForLog(t, msgLoopStarted, processReadyBound)
	p.waitForLog(t, msgEstablished, readinessBound)
	signalledAt := p.signal(t, syscall.SIGTERM)
	p.waitExit(t)

	assertCleanExit(t, p)
	assertExitWithin(t, p, signalledAt, "the signal")
	assertNoSessions(t, s.sqlDB, p, s.appName(1))
	if endpoint != "" && strings.Contains(p.stdoutText(), endpoint) {
		t.Errorf("stdout mentions the OTLP endpoint %q:\n%s", endpoint, p.stdoutText())
	}
}

func TestShutdownProcess_TracingUnreachable(t *testing.T) {
	idleWorkerExitsCleanly(t, closedLocalEndpoint(t))
}

func TestShutdownProcess_TracingExportOff(t *testing.T) {
	idleWorkerExitsCleanly(t, "")
}

// assertExitZero requires exit status 0 (not a signal) and an empty stderr.
func assertExitZero(t *testing.T, p *workerProcess, role string) {
	t.Helper()
	<-p.exited
	if !p.state.Exited() || p.state.ExitCode() != 0 {
		t.Fatalf("cronos --role=%s ended with %v, want exit status 0; stdout:\n%s\nstderr:\n%s",
			role, p.state, p.stdoutText(), p.stderr.String())
	}
	if s := p.stderr.String(); s != "" {
		t.Errorf("cronos --role=%s stderr = %q, want empty", role, s)
	}
}

func TestShutdownProcess_TracingBothRolesToCollector(t *testing.T) {
	bin := buildCronos(t)
	// The collector is started before the processes, so its cleanup runs after theirs.
	collector := tracingtest.StartCollector(t)
	urls, sqlDB := newClaimTestDatabase(t)
	dbName := strings.TrimSuffix(urls.listenerApp, "_listen")
	rr := newRecordingReceiver(func(int, *http.Request) (int, string) { return http.StatusOK, "ok" })
	receiverURL := startReceiver(t, rr)

	apiAddr := freeLocalAddr(t)
	apiHost, apiPort, err := net.SplitHostPort(apiAddr)
	if err != nil {
		t.Fatal(err)
	}
	otlp := "OTEL_EXPORTER_OTLP_ENDPOINT=" + collector.Endpoint()
	apiProc := startCronosProcess(t, bin, "api", []string{
		"DATABASE_URL=" + withApplicationName(t, urls.pool, dbName+"_api"),
		"API_HOST=" + apiHost, "API_PORT=" + apiPort, otlp,
	})
	workerProc := startWorkerProcess(t, bin,
		append(workerEnv(withApplicationName(t, urls.pool, dbName+"_worker1"), drainShutdownTimeout, 3), otlp))
	workerProc.waitForLog(t, msgLoopStarted, processReadyBound)

	base := "http://" + apiAddr
	client := &http.Client{}
	waitForHealth(t, client, base)

	status, sub := postWorkflow(t, client, base, receiverURL, []markedTask{{name: "A"}, {name: "B", prereqs: []string{"A"}}})
	if status != http.StatusCreated {
		t.Fatalf("POST /api/v1/workflows = %d, want 201", status)
	}
	pollWithin(t, processReadyBound, "Workflow Succeeded", func(ctx context.Context) bool {
		return readWorkflowStatus(ctx, t, sqlDB, sub.ID) == "Succeeded"
	})

	apiProc.signal(t, syscall.SIGTERM)
	workerProc.signal(t, syscall.SIGTERM)
	apiProc.waitExit(t)
	workerProc.waitExit(t)
	assertExitZero(t, apiProc, "api")
	assertCleanExit(t, workerProc)

	assertBothRolesTrace(t, collector.Spans(), sub.ID)
	if n := len(rr.requests()); n != 2 {
		t.Errorf("receiver got %d requests, want 2", n)
	}
}

// waitForHealth waits, bounded, until the API process answers GET /api/v1/health with 200.
func waitForHealth(t *testing.T, client *http.Client, base string) {
	t.Helper()
	pollWithin(t, processReadyBound, "API health answers 200", func(ctx context.Context) bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/health", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
}

// spanRole is a received span's cronos.role resource attribute.
func spanRole(s tracingtest.ReceivedSpan) string { return s.Resource[string(tracing.KeyRole)] }

// dumpReceived renders received spans for a failure message.
func dumpReceived(spans []tracingtest.ReceivedSpan) string {
	var b strings.Builder
	for _, s := range spans {
		b.WriteString(s.Name + " trace=" + s.TraceID + " span=" + s.SpanID + " parent=" + s.ParentSpanID +
			" role=" + spanRole(s) + "\n")
	}
	return b.String()
}

// assertBothRolesTrace requires the API's POST /api/v1/workflows server span in its own trace, and
// the Workflow trace (ID = wfID without hyphens) rooted only at the API's workflow submission,
// linked to that server span, with two of each Worker lifecycle span from cronos.role=worker.
func assertBothRolesTrace(t *testing.T, spans []tracingtest.ReceivedSpan, wfID string) {
	t.Helper()
	reqIdx := slices.IndexFunc(spans, func(s tracingtest.ReceivedSpan) bool {
		return s.Name == "POST /api/v1/workflows" && spanRole(s) == "api"
	})
	if reqIdx < 0 {
		t.Fatalf("no POST /api/v1/workflows span from cronos.role=api; collector holds:\n%s", dumpReceived(spans))
	}
	reqSpan := spans[reqIdx]
	wfTrace := strings.ReplaceAll(wfID, "-", "")
	if reqSpan.Kind != otlpSpanKindServer {
		t.Errorf("request span kind = %d, want %d (server)", reqSpan.Kind, otlpSpanKindServer)
	}
	if reqSpan.TraceID == wfTrace {
		t.Errorf("request span is in the Workflow trace %s, want its own trace", wfTrace)
	}

	inTrace := slices.DeleteFunc(slices.Clone(spans), func(s tracingtest.ReceivedSpan) bool { return s.TraceID != wfTrace })
	roots := slices.DeleteFunc(slices.Clone(inTrace), func(s tracingtest.ReceivedSpan) bool { return s.ParentSpanID != "" })
	if len(roots) != 1 {
		t.Fatalf("Workflow trace %s has %d roots, want 1; collector holds:\n%s", wfTrace, len(roots), dumpReceived(spans))
	}
	root := roots[0]
	if root.Name != tracing.SpanWorkflowSubmission || spanRole(root) != "api" {
		t.Errorf("root = %q with cronos.role %q, want %q from api", root.Name, spanRole(root), tracing.SpanWorkflowSubmission)
	}
	if want := (tracingtest.ReceivedLink{TraceID: reqSpan.TraceID, SpanID: reqSpan.SpanID}); !slices.Contains(root.Links, want) {
		t.Errorf("submission root links = %v, want a link to the request span %v", root.Links, want)
	}

	// Two Tasks, each claimed, executed and committed once; each success commit evaluates the DAG.
	for _, name := range []string{tracing.SpanTaskClaim, tracing.SpanWebhookExecution, tracing.SpanTaskCommit, tracing.SpanDAGEvaluation} {
		named := slices.DeleteFunc(slices.Clone(inTrace), func(s tracingtest.ReceivedSpan) bool { return s.Name != name })
		if len(named) != 2 {
			t.Errorf("Workflow trace has %d %q spans, want 2; collector holds:\n%s", len(named), name, dumpReceived(spans))
		}
		for _, s := range named {
			if role := spanRole(s); role != "worker" {
				t.Errorf("%q span has cronos.role %q, want worker", name, role)
			}
		}
	}
}
