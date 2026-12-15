package api_test

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"cronos/internal/api"
)

func TestServer_Routing(t *testing.T) {
	srv := api.NewServer("127.0.0.1:0", time.Second, slog.New(slog.DiscardHandler), noopTracer())

	called := false
	srv.Handle("GET /test", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	lc := net.ListenConfig{}
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()

	time.Sleep(10 * time.Millisecond)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ln.Addr().String()+"/test", http.NoBody)
	if err != nil {
		t.Fatalf("failed to create GET request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("failed to GET: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
	if !called {
		t.Error("handler was not called")
	}

	req404, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ln.Addr().String()+"/unknown", http.NoBody)
	if err != nil {
		t.Fatalf("failed to create GET request: %v", err)
	}
	resp404, err := http.DefaultClient.Do(req404)
	if err != nil {
		t.Fatalf("failed to GET: %v", err)
	}
	defer resp404.Body.Close()
	if resp404.StatusCode != http.StatusNotFound {
		t.Errorf("expected 404, got %d", resp404.StatusCode)
	}

	req405, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+ln.Addr().String()+"/test", http.NoBody)
	if err != nil {
		t.Fatalf("failed to create POST request: %v", err)
	}
	resp405, err := http.DefaultClient.Do(req405)
	if err != nil {
		t.Fatalf("failed to POST: %v", err)
	}
	defer resp405.Body.Close()
	if resp405.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("expected 405, got %d", resp405.StatusCode)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Errorf("expected nil error on shutdown, got %v", err)
	}
}

func TestServer_GracefulShutdown(t *testing.T) {
	srv := api.NewServer("127.0.0.1:0", 500*time.Millisecond, slog.New(slog.DiscardHandler), noopTracer())

	reqStarted := make(chan struct{})
	reqFinish := make(chan struct{})

	srv.Handle("GET /slow", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(reqStarted)
		<-reqFinish
		w.WriteHeader(http.StatusOK)
	}))

	lc := net.ListenConfig{}
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()

	time.Sleep(10 * time.Millisecond)

	respCh := make(chan *http.Response, 1)
	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+ln.Addr().String()+"/slow", http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err == nil && resp != nil {
			_ = resp.Body.Close()
		}
		respCh <- resp
	}()

	<-reqStarted
	cancel()

	close(reqFinish)
	resp := <-respCh
	if resp != nil {
		if resp.StatusCode != http.StatusOK {
			t.Errorf("expected 200, got %d", resp.StatusCode)
		}
	} else {
		t.Error("expected response, got nil")
	}

	if err := <-errCh; err != nil {
		t.Errorf("expected nil error on shutdown, got %v", err)
	}
}

func TestServer_GraceOverrun(t *testing.T) {
	srv := api.NewServer("127.0.0.1:0", 50*time.Millisecond, slog.New(slog.DiscardHandler), noopTracer())

	reqStarted := make(chan struct{})

	srv.Handle("GET /hang", http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(reqStarted)
		<-r.Context().Done()
	}))

	lc := net.ListenConfig{}
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()

	time.Sleep(10 * time.Millisecond)

	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+ln.Addr().String()+"/hang", http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err == nil && resp != nil {
			_ = resp.Body.Close()
		}
	}()

	<-reqStarted
	cancel()

	if err := <-errCh; err != nil {
		t.Errorf("expected nil error on overrun, got %v", err)
	}
}

func TestServer_Run_BindFailure(t *testing.T) {
	lc := net.ListenConfig{}
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	srv := api.NewServer(ln.Addr().String(), time.Second, slog.New(slog.DiscardHandler), noopTracer())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	if err := srv.Run(ctx); err == nil {
		t.Error("expected error due to bind failure, got nil")
	}
}
