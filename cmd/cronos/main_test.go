package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"cronos/internal/config"
	"cronos/internal/db"
	"cronos/internal/tracing"
	"cronos/internal/tracing/tracingtest"
	"cronos/internal/worker"
)

func mockInitDB(_ context.Context, _ *config.Config) (*db.Pools, error) {
	mainPool, err := openUnconnectedPool()
	if err != nil {
		return nil, err
	}
	heartbeatPool, err := openUnconnectedPool()
	if err != nil {
		_ = mainPool.Close()
		return nil, err
	}
	return &db.Pools{Main: mainPool, Heartbeat: heartbeatPool}, nil
}

func freePort(t *testing.T) string {
	t.Helper()
	lc := net.ListenConfig{}
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to get free port: %v", err)
	}
	defer ln.Close()
	_, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("failed to split host port: %v", err)
	}
	return portStr
}

func TestRunAPI(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	t.Setenv("API_HOST", "127.0.0.1")
	t.Setenv("API_PORT", freePort(t))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := run(ctx, []string{"--role=api"}, mockInitDB)
	if err != nil {
		t.Errorf("expected no error for valid role 'api', got %v", err)
	}
}

func TestRunWorker(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := run(ctx, []string{"--role=worker"}, mockInitDB)
	if err != nil {
		t.Errorf("expected no error for valid role 'worker', got %v", err)
	}
}

func TestSignalHandling(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	t.Setenv("API_HOST", "127.0.0.1")
	t.Setenv("API_PORT", freePort(t))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := run(ctx, []string{"--role=api"}, mockInitDB)
	if err != nil {
		t.Errorf("expected no error on context cancellation, got %v", err)
	}
}

func TestInvalidRole(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	err := run(context.Background(), []string{}, mockInitDB)
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for missing role, got %v", err)
	}

	err = run(context.Background(), []string{"--role=invalid"}, mockInitDB)
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for invalid role, got %v", err)
	}

	err = run(context.Background(), []string{"--unknown=flag"}, mockInitDB)
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp for unknown flag, got %v", err)
	}
}

func TestRunAPI_BindFailure(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	t.Setenv("API_HOST", "127.0.0.1")
	port := freePort(t)
	t.Setenv("API_PORT", port)

	lc := net.ListenConfig{}
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:"+port)
	if err != nil {
		t.Fatalf("failed to hold port: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	err = run(ctx, []string{"--role=api"}, mockInitDB)
	if err == nil {
		t.Error("expected error due to bind failure, got nil")
	}
}

// TestRunAPI_ServesWorkflowStatusRoute checks that runAPI registers GetWorkflowRoute: a malformed
// identifier gets the handler's 400 envelope, where a missing route would get the router's
// plain-text 404. The identifier is rejected before any read, so mockInitDB's unconnected pool is never read.
func TestRunAPI_ServesWorkflowStatusRoute(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	t.Setenv("API_HOST", "127.0.0.1")
	port := freePort(t)
	t.Setenv("API_PORT", port)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"--role=api"}, mockInitDB)
	}()

	url := "http://127.0.0.1:" + port + "/api/v1/workflows/not-a-uuid"
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var resp *http.Response
	for resp == nil {
		select {
		case err := <-done:
			t.Fatalf("run returned before serving: %v", err)
		case <-ctx.Done():
			t.Fatal("API server did not become ready")
		case <-tick.C:
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			resp, err = http.DefaultClient.Do(req)
			if err != nil {
				if errors.Is(err, syscall.ECONNREFUSED) {
					continue
				}
				t.Fatalf("GET: %v", err)
			}
		}
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("close response body: %v", closeErr)
		}
	}()
	var env struct {
		ErrorCode string `json:"error_code"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest || resp.Header.Get("Content-Type") != "application/json" || env.ErrorCode != "bad-request" {
		t.Errorf("got %d %q error_code %q, want 400 application/json bad-request",
			resp.StatusCode, resp.Header.Get("Content-Type"), env.ErrorCode)
	}

	http.DefaultClient.CloseIdleConnections()
	cancel()
	if err := <-done; err != nil {
		t.Errorf("run() = %v, want nil after cancel", err)
	}
}

// openUnconnectedPool returns a pgx pool handle that never dials unless used; run's deferred Close
// releases it.
func openUnconnectedPool() (*sql.DB, error) {
	pool, err := sql.Open("pgx", "postgres://dummy:5432/db")
	if err != nil {
		return nil, fmt.Errorf("open unconnected pool: %w", err)
	}
	return pool, nil
}

// mockInitDBMissingHeartbeat returns a non-nil container whose Heartbeat pool is nil.
func mockInitDBMissingHeartbeat(_ context.Context, _ *config.Config) (*db.Pools, error) {
	mainPool, err := openUnconnectedPool()
	if err != nil {
		return nil, err
	}
	return &db.Pools{Main: mainPool}, nil
}

// captureStdout redirects os.Stdout to a pipe so the JSON log lines that run writes can be read.
// finish restores slog's default logger, the log package's output and flags, and os.Stdout, then returns the captured lines parsed as
// JSON. It is idempotent and also registered with t.Cleanup.
func captureStdout(t *testing.T) (finish func() []map[string]any) {
	t.Helper()
	origLogger := slog.Default()
	origLogWriter := log.Writer()
	origLogFlags := log.Flags()
	origStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stdout = w

	var buf bytes.Buffer
	copied := make(chan struct{})
	go func() {
		defer close(copied)
		_, _ = io.Copy(&buf, r)
	}()

	var once sync.Once
	var lines []map[string]any
	finish = func() []map[string]any {
		once.Do(func() {
			slog.SetDefault(origLogger)
			// slog.SetDefault does not restore the log package when origLogger has slog's built-in
			// handler, so log would keep writing to the pipe closed below.
			log.SetOutput(origLogWriter)
			log.SetFlags(origLogFlags)
			os.Stdout = origStdout
			_ = w.Close()
			<-copied
			_ = r.Close()
			for line := range strings.SplitSeq(buf.String(), "\n") {
				if strings.TrimSpace(line) == "" {
					continue
				}
				var entry map[string]any
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Errorf("captured line is not JSON: %q: %v", line, err)
					continue
				}
				lines = append(lines, entry)
			}
		})
		return lines
	}
	t.Cleanup(func() { finish() })
	return finish
}

func indexOfMessage(lines []map[string]any, msg string) int {
	for i, l := range lines {
		if l["msg"] == msg {
			return i
		}
	}
	return -1
}

// workerRole is the role value the worker start line carries (TC-42).
const workerRole = "worker"

func TestRunWorker_LogsStartAndShutdown(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	bound, cancelBound := context.WithTimeout(t.Context(), time.Second)
	defer cancelBound()
	root, cancelRoot := context.WithCancel(bound)
	cancelRoot()

	finish := captureStdout(t)
	err := run(root, []string{"--role=worker"}, mockInitDB)
	boundErr := bound.Err()
	lines := finish()

	if err != nil {
		t.Fatalf("run() = %v, want nil", err)
	}
	if boundErr != nil {
		t.Errorf("run() returned after the 1 s bound: %v", boundErr)
	}
	start := indexOfMessage(lines, "starting cronos")
	stop := indexOfMessage(lines, "received shutdown signal, exiting")
	if start < 0 || stop < 0 || start > stop {
		t.Fatalf("want 'starting cronos' before 'received shutdown signal, exiting', got %v", lines)
	}
	if role := lines[start]["role"]; role != workerRole {
		t.Errorf("starting cronos role = %v, want worker", role)
	}
}

func TestRunWorker_MissingPoolFailsInit(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	finish := captureStdout(t)
	err := run(ctx, []string{"--role=worker"}, mockInitDBMissingHeartbeat)
	lines := finish()

	if !errors.Is(err, worker.ErrInvalidDependency) {
		t.Fatalf("run() = %v, want worker.ErrInvalidDependency", err)
	}
	if !strings.Contains(err.Error(), "worker init:") || !strings.Contains(err.Error(), "Heartbeat pool") {
		t.Errorf("run() error %q, want it to contain 'worker init:' and 'Heartbeat pool'", err)
	}
	if indexOfMessage(lines, "starting cronos") >= 0 {
		t.Errorf("'starting cronos' logged although Init failed: %v", lines)
	}
	if indexOfMessage(lines, "worker loop started") >= 0 {
		t.Errorf("'worker loop started' logged although Init failed, want Run never called: %v", lines)
	}
}

func TestRunWorker_InvalidIntervalRejectedByConfig(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	t.Setenv("LISTEN_FALLBACK_SWEEP_SECONDS", "0")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	finish := captureStdout(t)
	err := run(ctx, []string{"--role=worker"}, mockInitDB)
	lines := finish()

	if err == nil || !strings.Contains(err.Error(), "LISTEN_FALLBACK_SWEEP_SECONDS") {
		t.Fatalf("run() = %v, want an error naming LISTEN_FALLBACK_SWEEP_SECONDS", err)
	}
	if indexOfMessage(lines, "starting cronos") >= 0 {
		t.Errorf("'starting cronos' logged although config was invalid: %v", lines)
	}
	if indexOfMessage(lines, "worker loop started") >= 0 {
		t.Errorf("'worker loop started' logged although config was invalid, want Run never called: %v", lines)
	}
}

// ---------------------------------------------------------------------------
// TC-160 (unit): tracing wiring in run. These tests set environment variables and the startTracing
// seam, so none runs in parallel.
// ---------------------------------------------------------------------------

// apiRun is a run(--role=api) on a free port, with the result delivered on done.
type apiRun struct {
	base   string
	cancel context.CancelFunc
	done   chan error
}

// startAPIRun starts run with --role=api and waits until it answers HTTP.
func startAPIRun(t *testing.T) *apiRun {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	t.Setenv("API_HOST", "127.0.0.1")
	port := freePort(t)
	t.Setenv("API_PORT", port)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	r := &apiRun{base: "http://127.0.0.1:" + port, cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- run(ctx, []string{"--role=api"}, mockInitDB) }()

	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-r.done:
			t.Fatalf("run returned before serving: %v", err)
		case <-ctx.Done():
			t.Fatal("API server did not become ready")
		case <-tick.C:
		}
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", "127.0.0.1:"+port)
		if err == nil {
			_ = conn.Close()
			return r
		}
	}
}

// do sends one request and returns its status after reading the body.
func (r *apiRun) do(t *testing.T, method, path, key, body string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, r.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// stop cancels run and requires it to return nil.
func (r *apiRun) stop(t *testing.T) {
	t.Helper()
	http.DefaultClient.CloseIdleConnections()
	r.cancel()
	if err := <-r.done; err != nil {
		t.Fatalf("run() = %v, want nil", err)
	}
}

// findReceived returns the received spans named name.
func findReceived(spans []tracingtest.ReceivedSpan, name string) []tracingtest.ReceivedSpan {
	var out []tracingtest.ReceivedSpan
	for _, s := range spans {
		if s.Name == name {
			out = append(out, s)
		}
	}
	return out
}

// OTLP enum values: SPAN_KIND_SERVER and STATUS_CODE_ERROR.
const (
	otlpKindServer  = 2
	otlpStatusError = 2
)

// apiResourceRole is the cronos.role resource attribute of spans from run(--role=api).
const apiResourceRole = "api"

func TestRunAPI_ExportsRequestSpanAndFlushesOnShutdown(t *testing.T) {
	collector := tracingtest.StartCollector(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.Endpoint())
	t.Setenv("OTEL_SERVICE_NAME", "cronos-tc160")
	finish := captureStdout(t)
	r := startAPIRun(t)
	r.do(t, http.MethodGet, "/api/v1/health", "", "")
	r.stop(t)
	if indexOfMessage(finish(), "tracing shutdown failed") >= 0 {
		t.Error("clean shutdown logged a tracing WARN")
	}

	spans := findReceived(collector.Spans(), "GET /api/v1/health")
	if len(spans) != 1 {
		t.Fatalf("collector holds %d GET /api/v1/health spans, want 1 (flushed at shutdown): %+v", len(spans), collector.Spans())
	}
	s := spans[0]
	if s.Kind != otlpKindServer || s.Resource["service.name"] != "cronos-tc160" || s.Resource["cronos.role"] != apiResourceRole {
		t.Errorf("span = %+v", s)
	}
}

func TestRunAPI_ExportsFailedSubmissionRequestSpan(t *testing.T) {
	collector := tracingtest.StartCollector(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.Endpoint())
	captureStdout(t)
	r := startAPIRun(t)
	status := r.do(t, http.MethodPost, "/api/v1/workflows", "123e4567-e89b-42d3-a456-426614174000",
		`{"tasks":[{"id":"A","payload":{"url":"http://receiver.test/hook"}}]}`)
	if status != http.StatusInternalServerError {
		t.Fatalf("submission status = %d, want 500 (unconnected pool)", status)
	}
	r.stop(t)

	spans := findReceived(collector.Spans(), "POST /api/v1/workflows")
	if len(spans) != 1 || spans[0].StatusCode != otlpStatusError || spans[0].StatusMessage != "HTTP 500" {
		t.Fatalf("request spans = %+v, want one with error status HTTP 500", spans)
	}
	if n := len(findReceived(collector.Spans(), "workflow submission")); n != 0 {
		t.Errorf("%d submission spans for a failed submission", n)
	}
}

func TestRunWorker_ShutsDownTracingCleanly(t *testing.T) {
	collector := tracingtest.StartCollector(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.Endpoint())
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	finish := captureStdout(t)
	err := run(ctx, []string{"--role=worker"}, mockInitDB)
	lines := finish()
	if err != nil {
		t.Fatalf("run() = %v, want nil", err)
	}
	if indexOfMessage(lines, "tracing shutdown failed") >= 0 {
		t.Errorf("tracing WARN on a clean shutdown: %v", lines)
	}
}

func TestRun_TracingShutdownWarnsOnUnreachableCollector(t *testing.T) {
	port := freePort(t) // closed once freePort returns
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:"+port)
	finish := captureStdout(t)
	r := startAPIRun(t)
	r.do(t, http.MethodGet, "/api/v1/workflows/not-a-uuid", "", "")
	r.stop(t)
	lines := finish()

	var warns []map[string]any
	for _, l := range lines {
		if l["msg"] == "tracing shutdown failed" {
			warns = append(warns, l)
		}
	}
	if len(warns) != 1 {
		t.Fatalf("%d tracing WARN entries, want exactly 1: %v", len(warns), lines)
	}
	w := warns[0]
	for k := range w {
		switch k {
		case "time", "level", "msg", "reason":
		default:
			t.Errorf("WARN has attribute %q: %v", k, w)
		}
	}
	if w["level"] != "WARN" || (w["reason"] != "timeout" && w["reason"] != "export_error") {
		t.Errorf("WARN = %v", w)
	}
	for _, l := range lines {
		raw, err := json.Marshal(l)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), port) && l["msg"] == "tracing shutdown failed" {
			t.Errorf("endpoint port in WARN: %s", raw)
		}
	}
}

func TestRun_ExportOff(t *testing.T) {
	collector := tracingtest.StartCollector(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", collector.Endpoint())
	finish := captureStdout(t)
	r := startAPIRun(t)
	r.do(t, http.MethodGet, "/api/v1/workflows/not-a-uuid", "", "")
	r.stop(t)
	if indexOfMessage(finish(), "tracing shutdown failed") >= 0 {
		t.Error("tracing WARN with export off")
	}
	if n := collector.ExportCount(); n != 0 {
		t.Errorf("collector received %d Export calls with export off", n)
	}
}

func TestRun_InvalidEndpointFailsWithoutEcho(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "ftp://SENTINEL-HOST:4317")
	err := run(t.Context(), []string{"--role=api"}, mockInitDB)
	if err == nil || !strings.HasPrefix(err.Error(), "config load: config: OTEL_EXPORTER_OTLP_ENDPOINT must be") {
		t.Fatalf("run() = %v, want the config load endpoint error", err)
	}
	if strings.Contains(err.Error(), "SENTINEL-HOST") {
		t.Errorf("error echoes the value: %v", err)
	}
}

// errTracingStartSentinel is the error the replaced startTracing returns.
var errTracingStartSentinel = errors.New("tracing start sentinel")

func TestRun_TracingInitErrorIsWrapped(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dummy:5432/db")
	orig := startTracing
	startTracing = func(context.Context, tracing.Settings) (*tracing.Provider, error) {
		return nil, errTracingStartSentinel
	}
	t.Cleanup(func() { startTracing = orig })

	initCalled := false
	initDB := func(ctx context.Context, cfg *config.Config) (*db.Pools, error) {
		initCalled = true
		return mockInitDB(ctx, cfg)
	}
	err := run(t.Context(), []string{"--role=worker"}, initDB)
	if !errors.Is(err, errTracingStartSentinel) || !strings.HasPrefix(err.Error(), "tracing init:") {
		t.Fatalf("run() = %v, want the sentinel wrapped as tracing init:", err)
	}
	if initCalled {
		t.Error("initDB called after tracing init failed")
	}
}
