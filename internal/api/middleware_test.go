package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"cronos/internal/api"
)

func TestRequestIDInjector_HeaderAndContext(t *testing.T) {
	tests := []struct {
		name    string
		inbound string
	}{
		{name: "no inbound header"},
		{name: "spoofed inbound header", inbound: "spoofed"},
		{name: "control characters and excessive length", inbound: "evil\x00\x1b[31m" + strings.Repeat("A", 2048)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var ctxID string
			h := api.RequestIDInjector(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctxID = api.RequestIDFromContext(r.Context())
				w.WriteHeader(http.StatusNoContent)
			}))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", http.NoBody)
			if tt.inbound != "" {
				req.Header["X-Request-Id"] = []string{tt.inbound}
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			// Result reflects the headers as they were when the handler first
			// wrote, proving the ID was set before downstream code ran (FR-006).
			res := rec.Result()
			defer res.Body.Close()
			got := res.Header.Get("X-Request-ID")
			if !uuidV4Pattern.MatchString(got) {
				t.Fatalf("X-Request-ID %q is not a lowercase v4 UUID", got)
			}
			if ctxID != got {
				t.Errorf("RequestIDFromContext = %q, want header value %q", ctxID, got)
			}
			if tt.inbound != "" && (got == tt.inbound || ctxID == tt.inbound) {
				t.Errorf("inbound X-Request-ID %q was not ignored", tt.inbound)
			}
			if rec.Code != http.StatusNoContent {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusNoContent)
			}
		})
	}
}

func TestRequestIDInjector_UniquePerRequest(t *testing.T) {
	const n = 1000

	h := api.RequestIDInjector(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	seen := make(map[string]struct{}, n)
	for range n {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", http.NoBody))
		seen[rec.Header().Get("X-Request-ID")] = struct{}{}
	}

	if len(seen) != n {
		t.Errorf("got %d distinct request IDs over %d requests, want %d", len(seen), n, n)
	}
}

func TestRequestIDFromContext_Absent(t *testing.T) {
	if got := api.RequestIDFromContext(context.Background()); got != "" {
		t.Errorf("RequestIDFromContext(empty ctx) = %q, want \"\"", got)
	}
}

var (
	errFlushFailed = errors.New("flush failed")
	errWriteFailed = errors.New("write failed")
)

// decodeLogLines decodes each JSON log line in buf.
func decodeLogLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()

	var entries []map[string]any
	sc := bufio.NewScanner(bytes.NewReader(buf.Bytes()))
	for sc.Scan() {
		var e map[string]any
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatalf("log line %q is not JSON: %v", sc.Text(), err)
		}
		entries = append(entries, e)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("failed to scan log output: %v", err)
	}
	return entries
}

// serveLogged serves req through RequestIDInjector and LoggingMiddleware into
// w, and returns the decoded log entries and their raw text.
func serveLogged(t *testing.T, w http.ResponseWriter, req *http.Request, inner http.Handler) (entries []map[string]any, raw string) {
	t.Helper()

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	api.RequestIDInjector(api.LoggingMiddleware(logger, inner)).ServeHTTP(w, req)
	return decodeLogLines(t, &buf), buf.String()
}

// assertKeys fails unless entry has exactly the keys want plus time, level and msg.
func assertKeys(t *testing.T, entry map[string]any, want ...string) {
	t.Helper()

	want = append(want, "time", "level", "msg")
	if len(entry) != len(want) {
		t.Errorf("entry has keys %v, want exactly %v", entry, want)
	}
	for _, k := range want {
		if _, ok := entry[k]; !ok {
			t.Errorf("entry %v is missing key %q", entry, k)
		}
	}
}

func TestLoggingMiddleware_Entries(t *testing.T) {
	tests := []struct {
		name       string
		inner      http.HandlerFunc
		wantStatus int
	}{
		{"explicit 200 with body", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ok")
		}, http.StatusOK},
		{"writes nothing", func(http.ResponseWriter, *http.Request) {}, http.StatusOK},
		{"write only", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "ok")
		}, http.StatusOK},
		{"404", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}, http.StatusNotFound},
		{"503", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}, http.StatusServiceUnavailable},
		{"first status wins", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			w.WriteHeader(http.StatusInternalServerError)
		}, http.StatusCreated},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/p", http.NoBody)
			entries, _ := serveLogged(t, rec, req, tt.inner)

			if len(entries) != 2 {
				t.Fatalf("got %d log entries, want 2: %v", len(entries), entries)
			}
			start, end := entries[0], entries[1]
			id := rec.Header().Get("X-Request-ID")

			if start["msg"] != "request started" {
				t.Errorf("first entry msg = %v, want \"request started\"", start["msg"])
			}
			assertKeys(t, start, "method", "path", "request_id")
			if end["msg"] != "request completed" {
				t.Errorf("second entry msg = %v, want \"request completed\"", end["msg"])
			}
			assertKeys(t, end, "method", "path", "status", "duration", "request_id")

			for _, e := range entries {
				if e["level"] != "INFO" || e["method"] != http.MethodGet || e["path"] != "/p" || e["request_id"] != id {
					t.Errorf("entry %v: want level INFO, method GET, path /p, request_id %q", e, id)
				}
			}
			if status, ok := end["status"].(float64); !ok || int(status) != tt.wantStatus || int(status) != rec.Code {
				t.Errorf("logged status = %v, want %d (sent %d)", end["status"], tt.wantStatus, rec.Code)
			}
			if d, ok := end["duration"].(float64); !ok || d < 0 {
				t.Errorf("logged duration = %v, want a non-negative number of nanoseconds", end["duration"])
			}
		})
	}
}

func TestLoggingMiddleware_OmitsQueryHeadersAndBodies(t *testing.T) {
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/p?probe=1&secret=qs-secret", strings.NewReader("body-secret"))
	req.Header.Set("Authorization", "Bearer hdr-secret")
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Errorf("failed to read body: %v", err)
		}
		_, _ = io.WriteString(w, "resp-secret")
	})

	entries, raw := serveLogged(t, httptest.NewRecorder(), req, inner)

	for _, e := range entries {
		if e["path"] != "/p" {
			t.Errorf("logged path = %v, want /p", e["path"])
		}
	}
	for _, secret := range []string{"qs-secret", "hdr-secret", "body-secret", "resp-secret"} {
		if strings.Contains(raw, secret) {
			t.Errorf("log output contains %q:\n%s", secret, raw)
		}
	}
}

// nonFlushingWriter is a ResponseWriter with no optional capabilities.
type nonFlushingWriter struct {
	header http.Header
}

func (w *nonFlushingWriter) Header() http.Header         { return w.header }
func (w *nonFlushingWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *nonFlushingWriter) WriteHeader(int)             {}

// failingFlushWriter is a ResponseWriter whose flush always fails.
type failingFlushWriter struct {
	*httptest.ResponseRecorder
}

func (w failingFlushWriter) FlushError() error { return errFlushFailed }

// failingWriteWriter is a ResponseWriter whose Write always fails.
type failingWriteWriter struct {
	header http.Header
}

func (w *failingWriteWriter) Header() http.Header       { return w.header }
func (w *failingWriteWriter) Write([]byte) (int, error) { return 0, errWriteFailed }
func (w *failingWriteWriter) WriteHeader(int)           {}

func TestLoggingMiddleware_PreservesWriterCapabilities(t *testing.T) {
	t.Run("ResponseController reports ErrNotSupported", func(t *testing.T) {
		var flushErr error
		inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			flushErr = http.NewResponseController(w).Flush()
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/p", http.NoBody)
		serveLogged(t, &nonFlushingWriter{header: http.Header{}}, req, inner)

		if !errors.Is(flushErr, http.ErrNotSupported) {
			t.Errorf("Flush error = %v, want http.ErrNotSupported", flushErr)
		}
	})

	t.Run("ResponseController propagates inner flush error", func(t *testing.T) {
		var flushErr error
		inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			flushErr = http.NewResponseController(w).Flush()
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/p", http.NoBody)
		serveLogged(t, failingFlushWriter{httptest.NewRecorder()}, req, inner)

		if !errors.Is(flushErr, errFlushFailed) {
			t.Errorf("Flush error = %v, want errFlushFailed", flushErr)
		}
	})

	t.Run("Write error is wrapped and matches the cause", func(t *testing.T) {
		var (
			n        int
			writeErr error
		)
		inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			n, writeErr = w.Write([]byte("payload"))
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/p", http.NoBody)
		entries, _ := serveLogged(t, &failingWriteWriter{header: http.Header{}}, req, inner)

		if !errors.Is(writeErr, errWriteFailed) {
			t.Errorf("Write error = %v, want errors.Is(err, errWriteFailed)", writeErr)
		}
		if writeErr == nil || !strings.HasPrefix(writeErr.Error(), "api: write response: ") {
			t.Errorf("Write error = %v, want it wrapped with the \"api: write response: \" prefix", writeErr)
		}
		if n != 0 {
			t.Errorf("Write returned n = %d, want the inner writer's 0", n)
		}
		if len(entries) != 2 || entries[1]["status"] != float64(http.StatusOK) {
			t.Errorf("entries = %v, want completion status 200", entries)
		}
	})

	t.Run("http.Flusher assertion holds", func(t *testing.T) {
		inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			f, ok := w.(http.Flusher)
			if !ok {
				t.Fatal("wrapped writer does not implement http.Flusher")
			}
			f.Flush()
		})
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/p", http.NoBody)
		entries, _ := serveLogged(t, rec, req, inner)

		if !rec.Flushed {
			t.Error("Flush did not reach the inner writer")
		}
		if len(entries) != 2 || entries[1]["status"] != float64(http.StatusOK) {
			t.Errorf("entries = %v, want completion status 200", entries)
		}
	})

	t.Run("Unwrap returns the inner writer", func(t *testing.T) {
		rec := httptest.NewRecorder()
		inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			u, ok := w.(interface{ Unwrap() http.ResponseWriter })
			if !ok {
				t.Fatal("wrapped writer has no Unwrap method")
			}
			if u.Unwrap() != rec {
				t.Error("Unwrap did not return the inner writer")
			}
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/p", http.NoBody)
		serveLogged(t, rec, req, inner)
	})
}

func TestLoggingMiddleware_InformationalStatuses(t *testing.T) {
	tests := []struct {
		name       string
		inner      http.HandlerFunc
		wantStatus int
	}{
		{"101 is final", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusSwitchingProtocols)
		}, http.StatusSwitchingProtocols},
		{"103 is interim", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusEarlyHints)
			w.WriteHeader(http.StatusOK)
		}, http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/p", http.NoBody)
			entries, _ := serveLogged(t, httptest.NewRecorder(), req, tt.inner)

			if len(entries) != 2 || entries[1]["status"] != float64(tt.wantStatus) {
				t.Errorf("entries = %v, want completion status %d", entries, tt.wantStatus)
			}
		})
	}
}

// bodyLimitBytes is the request-body read cap required by SRS FR-27 (TC-47).
const bodyLimitBytes = 268_435_456

// zeroReader is an endless source of zero bytes, so large bodies can be
// streamed without being allocated.
type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// readTrackingBody is an empty body that records whether it was read.
type readTrackingBody struct {
	read bool
}

func (b *readTrackingBody) Read([]byte) (int, error) {
	b.read = true
	return 0, io.EOF
}

func TestBodySizeLimiter_ReadsBodyAtLimit(t *testing.T) {
	var (
		n   int64
		err error
	)
	h := api.BodySizeLimiter(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		n, err = io.Copy(io.Discard, r.Body)
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/read", io.LimitReader(zeroReader{}, bodyLimitBytes))
	h.ServeHTTP(httptest.NewRecorder(), req)

	if err != nil {
		t.Fatalf("reading a body of exactly the limit failed: %v", err)
	}
	if n != bodyLimitBytes {
		t.Errorf("read %d bytes, want %d", n, bodyLimitBytes)
	}
}

func TestBodySizeLimiter_DoesNotReadBody(t *testing.T) {
	body := &readTrackingBody{}
	calls := 0
	h := api.BodySizeLimiter(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		calls++
	}))

	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/x", body))

	if body.read {
		t.Error("limiter read the request body, want it left unread")
	}
	if calls != 1 {
		t.Errorf("inner handler invoked %d times, want 1", calls)
	}
}

func TestBodySizeLimiter_NoBodyUnchanged(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	})

	direct := httptest.NewRecorder()
	inner.ServeHTTP(direct, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", http.NoBody))
	limited := httptest.NewRecorder()
	api.BodySizeLimiter(inner).ServeHTTP(limited, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", http.NoBody))

	if limited.Code != direct.Code || !reflect.DeepEqual(limited.Header(), direct.Header()) || limited.Body.String() != direct.Body.String() {
		t.Errorf("limited response (%d %v %q) differs from direct (%d %v %q)",
			limited.Code, limited.Header(), limited.Body, direct.Code, direct.Header(), direct.Body)
	}
}

func TestOTelSpanCreator_Passthrough(t *testing.T) {
	var (
		calls  int
		gotReq *http.Request
		gotCtx context.Context
	)
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		gotReq, gotCtx = r, r.Context()
		w.Header().Set("X-Test", "1")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "payload")
	})

	direct := httptest.NewRecorder()
	inner.ServeHTTP(direct, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", http.NoBody))

	calls = 0
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", http.NoBody)
	wrapped := httptest.NewRecorder()
	api.OTelSpanCreator(inner).ServeHTTP(wrapped, req)

	if calls != 1 {
		t.Errorf("inner handler invoked %d times, want 1", calls)
	}
	if gotReq != req || gotCtx != req.Context() {
		t.Error("inner handler did not receive the unmodified request and context")
	}
	if wrapped.Code != direct.Code || !reflect.DeepEqual(wrapped.Header(), direct.Header()) || !bytes.Equal(wrapped.Body.Bytes(), direct.Body.Bytes()) {
		t.Errorf("wrapped response (%d %v %q) differs from direct (%d %v %q)",
			wrapped.Code, wrapped.Header(), wrapped.Body, direct.Code, direct.Header(), direct.Body)
	}
}
