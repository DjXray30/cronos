package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cronos/internal/api"
)

var errDatastoreDown = errors.New("datastore down")

type stubPinger struct {
	err            error
	block          bool
	timeoutChecked bool
	t              *testing.T
}

func (s *stubPinger) PingContext(ctx context.Context) error {
	if s.t != nil {
		// Check that a deadline is set and is <= 2 seconds from now
		deadline, ok := ctx.Deadline()
		if !ok {
			s.t.Error("expected deadline on ping context")
		} else if time.Until(deadline) > 2*time.Second {
			s.t.Errorf("expected deadline <= 2s, got %v", time.Until(deadline))
		}
		s.timeoutChecked = true
	}

	if s.block {
		<-ctx.Done()
		return fmt.Errorf("ping timeout: %w", ctx.Err())
	}
	return s.err
}

func TestHealthHandler_OK(t *testing.T) {
	pinger := &stubPinger{err: nil, t: t}
	logger := slog.New(slog.NewTextHandler(bytes.NewBuffer(nil), nil))
	handler := api.NewHealthHandler(pinger, logger)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/health", http.NoBody)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if !pinger.timeoutChecked {
		t.Error("expected pinger timeout to be checked")
	}

	if rec.Code != http.StatusOK {
		t.Errorf("expected status %d, got %d", http.StatusOK, rec.Code)
	}

	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("expected content type application/json, got %q", ct)
	}

	var resp api.HealthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode body: %v", err)
	}
	if resp.Status != "ok" {
		t.Errorf("expected status 'ok', got %q", resp.Status)
	}
}

func TestHealthHandler_Unavailable(t *testing.T) {
	pinger := &stubPinger{err: errDatastoreDown}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	handler := api.NewHealthHandler(pinger, logger)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/health", http.NoBody)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected status %d, got %d", http.StatusServiceUnavailable, rec.Code)
	}

	var resp api.HealthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode body: %v", err)
	}
	if resp.Status != "unavailable" {
		t.Errorf("expected status 'unavailable', got %q", resp.Status)
	}

	if strings.Contains(rec.Body.String(), errDatastoreDown.Error()) {
		t.Errorf("expected error text not to leak in body, but it did")
	}

	logOutput := logBuf.String()
	if !strings.Contains(logOutput, "datastore ping failed") || !strings.Contains(logOutput, errDatastoreDown.Error()) {
		t.Errorf("expected log to contain ping failure and error, got: %s", logOutput)
	}
}

func TestHealthHandler_ClientCancel(t *testing.T) {
	pinger := &stubPinger{block: true}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	handler := api.NewHealthHandler(pinger, logger)

	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/health", http.NoBody)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	rec := httptest.NewRecorder()

	cancel() // Cancel before or during serve to simulate timeout or client disconnect
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected status %d, got %d", http.StatusServiceUnavailable, rec.Code)
	}
}
