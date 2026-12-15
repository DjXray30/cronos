//go:build integration

package api_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"cronos/internal/api"
	"cronos/internal/config"
	"cronos/internal/db"
)

func TestHealthIntegration_TC22(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("skipping integration test: DATABASE_URL is unset")
	}

	cfg := &config.Config{
		DatabaseURL:    dbURL,
		DBMaxOpenConns: 2,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pools, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer pools.Close()

	srv := api.NewServer("127.0.0.1:0", time.Second, slog.New(slog.DiscardHandler), noopTracer())
	srv.Handle(api.HealthRoute, api.NewHealthHandler(pools.Main, slog.Default()))

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()

	time.Sleep(10 * time.Millisecond)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ln.Addr().String()+"/api/v1/health", http.NoBody)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 OK, got %d", resp.StatusCode)
	}

	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}

	var healthResp api.HealthResponse
	if err := json.NewDecoder(resp.Body).Decode(&healthResp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if healthResp.Status != "ok" {
		t.Errorf("expected status 'ok', got %q", healthResp.Status)
	}

	cancel()

	if err := <-errCh; err != nil {
		t.Errorf("expected nil error on shutdown, got %v", err)
	}
}
