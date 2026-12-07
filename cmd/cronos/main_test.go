package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"

	"cronos/internal/config"
	"cronos/internal/db"
)

func mockInitDB(_ context.Context, _ *config.Config) (*db.Pools, error) {
	return &db.Pools{}, nil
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
// plain-text 404. The identifier is rejected before any read, so mockInitDB's nil pool is unused.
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
