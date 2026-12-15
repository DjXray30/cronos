package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/trace"
)

const readHeaderTimeout = 5 * time.Second

// Server is the API Gateway HTTP server.
// Create with NewServer, register routes with Handle, then run exactly once with either Run or Serve.
type Server struct {
	addr            string
	mux             *http.ServeMux
	httpServer      *http.Server
	shutdownTimeout time.Duration
}

// NewServer constructs a Server on addr with the middleware chain installed.
// Graceful shutdown waits up to shutdownTimeout for in-flight requests. Each request gets one log
// entry on logger and one server span on tracer, which must not be nil.
func NewServer(addr string, shutdownTimeout time.Duration, logger *slog.Logger, tracer trace.Tracer) *Server {
	mux := http.NewServeMux()
	return &Server{
		addr: addr,
		mux:  mux,
		httpServer: &http.Server{
			Handler:           wrapMiddleware(mux, logger, tracer),
			ReadHeaderTimeout: readHeaderTimeout,
		},
		shutdownTimeout: shutdownTimeout,
	}
}

// Handle attaches h for a method-qualified http.ServeMux pattern (e.g. "GET /path").
func (s *Server) Handle(pattern string, h http.Handler) {
	s.mux.Handle(pattern, h)
}

// Run binds the Server's address and serves until ctx is cancelled.
// Errors on bind/serve failure; nil on graceful/forced shutdown.
func (s *Server) Run(ctx context.Context) error {
	lc := &net.ListenConfig{}
	ln, err := lc.Listen(context.WithoutCancel(ctx), "tcp", s.addr)
	if err != nil {
		return fmt.Errorf("api: listen on %s: %w", s.addr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve serves on ln until ctx is cancelled, then shuts down gracefully.
// Takes ownership of ln. Returns nil on graceful (or forced, after grace) shutdown.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	errCh := make(chan error, 1)
	go func() {
		errCh <- s.httpServer.Serve(ln)
	}()

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("api: serve: %w", err)
		}
		return nil
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.shutdownTimeout)
		defer cancel()

		if err := s.httpServer.Shutdown(shutdownCtx); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				slog.Warn("api server: graceful shutdown grace period exceeded, force closing")
			} else {
				slog.Warn("api server: shutdown error", "error", err)
			}
			_ = s.httpServer.Close()
		}

		<-errCh
		return nil
	}
}
