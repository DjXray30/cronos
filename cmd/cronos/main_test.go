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
