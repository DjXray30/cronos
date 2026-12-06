package api

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

// maxRequestBodyBytes is the most request-body bytes a handler can read.
const maxRequestBodyBytes = 256 << 20

// requestIDHeader is the response header that carries the request ID.
const requestIDHeader = "X-Request-ID"

// RFC 9562 bit masks applied to the random bytes of a UUIDv4.
const (
	uuidVersionMask = 0x0f // clears the version nibble of byte 6
	uuidVersion4    = 0x40 // sets version field to 4 in byte 6
	uuidVariantMask = 0x3f // clears the variant bits of byte 8
	uuidVariantRFC  = 0x80 // sets RFC 9562 variant (10xx) in byte 8
)

// requestIDKey is the private context key under which RequestIDInjector stores the request ID.
type requestIDKey struct{}

// BodySizeLimiter caps the number of request-body bytes downstream handlers can read at 256 MiB.
// Reads past cap fail with *http.MaxBytesError and the server closes the connection after replying.
func BodySizeLimiter(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
		next.ServeHTTP(w, r)
	})
}

// RequestIDInjector assigns each request a fresh UUID, sets it as the
// X-Request-ID response header, and stores it in the request context.
// Inbound X-Request-ID headers are never read.
func RequestIDInjector(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := newRequestID()
		w.Header().Set(requestIDHeader, id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
	})
}

// RequestIDFromContext returns the request ID stored by RequestIDInjector,
// or "" if ctx carries none.
func RequestIDFromContext(ctx context.Context) string {
	if id, ok := ctx.Value(requestIDKey{}).(string); ok {
		return id
	}
	return ""
}

// newRequestID returns a fresh lowercase UUIDv4 (xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx).
func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // intentional discard: crypto/rand.Read never returns an error since Go 1.24 (module floor: go 1.25)
	b[6] = b[6]&uuidVersionMask | uuidVersion4
	b[8] = b[8]&uuidVariantMask | uuidVariantRFC
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// OTelSpanCreator is where request tracing will go in S-24.
func OTelSpanCreator(next http.Handler) http.Handler {
	return next
}

// LoggingMiddleware emits a "request started", and a
// "request completed" with status and duration, per request.
func LoggingMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := RequestIDFromContext(r.Context())
		logger.LogAttrs(r.Context(), slog.LevelInfo, "request started",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.String("request_id", id),
		)

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		logger.LogAttrs(r.Context(), slog.LevelInfo, "request completed",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", rec.status),
			slog.Duration("duration", time.Since(start)),
			slog.String("request_id", id),
		)
	})
}

// statusRecorder wraps a ResponseWriter to capture the first final status code sent,
// while keeping the wrapped writer's extra abilities (eg: Flush) reachable.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

// recordStatus stores only the first status code (since net/http ignores later WriteHeader calls).
func (rec *statusRecorder) recordStatus(code int) {
	if rec.wroteHeader {
		return
	}
	rec.status = code
	rec.wroteHeader = true
}

// WriteHeader records final statuses (>=200 and 101, not interim 1xx), then delegates.
func (rec *statusRecorder) WriteHeader(code int) {
	if code >= http.StatusOK || code == http.StatusSwitchingProtocols {
		rec.recordStatus(code)
	}
	rec.ResponseWriter.WriteHeader(code)
}

// Write writes b and records 200 if no status was sent.
func (rec *statusRecorder) Write(b []byte) (int, error) {
	rec.recordStatus(http.StatusOK)
	n, err := rec.ResponseWriter.Write(b)
	if err != nil {
		return n, fmt.Errorf("api: write response: %w", err)
	}
	return n, nil
}

// FlushError flushes the wrapped writer and returns the result.
// Without FlushError, ResponseController.Flush stops at Flush
// and reports success even when flushing fails or is unsupported.
func (rec *statusRecorder) FlushError() error {
	rec.recordStatus(http.StatusOK)
	if err := http.NewResponseController(rec.ResponseWriter).Flush(); err != nil {
		return fmt.Errorf("api: flush response: %w", err)
	}
	return nil
}

// Flush keeps w.(http.Flusher) assertion working.
// Do not deduplicate into _ = rec.FlushError(), linter rejects this form.
func (rec *statusRecorder) Flush() {
	rec.recordStatus(http.StatusOK)
	_ = http.NewResponseController(rec.ResponseWriter).Flush()
}

// Unwrap returns the wrapped writer, so http.ResponseController can reach
// optional capabilities that the wrapped writer may lack (e.g. Hijack).
func (rec *statusRecorder) Unwrap() http.ResponseWriter {
	return rec.ResponseWriter
}

// wrapMiddleware wraps router h in the middleware chain,
// outermost to innermost: BodySizeLimiter → RequestIDInjector → OTelSpanCreator → LoggingMiddleware.
func wrapMiddleware(h http.Handler, logger *slog.Logger) http.Handler {
	return BodySizeLimiter(RequestIDInjector(OTelSpanCreator(LoggingMiddleware(logger, h))))
}
