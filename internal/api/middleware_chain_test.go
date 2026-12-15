package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"cronos/internal/api"
)

// asyncTimeout bounds every wait on work that completes after the client has
// its response (log records, handler results), so a missing event fails the
// test promptly instead of hanging until the go test -timeout.
const asyncTimeout = 5 * time.Second

// uuidV4Pattern matches a lowercase RFC 9562 version 4 UUID.
var uuidV4Pattern = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")

// startChainServer serves routes through a real api.Server (and so the full
// middleware chain) on a loopback listener, and returns its base URL with a
// client whose Transport is private to this server, so no connection is shared
// with other tests. The listener is bound before Serve starts, so requests may
// be sent immediately.
func startChainServer(t *testing.T, logger *slog.Logger, routes map[string]http.Handler) (string, *http.Client) {
	t.Helper()

	srv := api.NewServer("127.0.0.1:0", time.Second, logger, noopTracer())
	for pattern, h := range routes {
		srv.Handle(pattern, h)
	}

	lc := net.ListenConfig{}
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()

	t.Cleanup(func() {
		cancel()
		if err := <-errCh; err != nil {
			t.Errorf("Serve returned error: %v", err)
		}
	})

	client := &http.Client{Transport: &http.Transport{}}
	// Registered after the server's cleanup, so it runs first (LIFO).
	t.Cleanup(client.CloseIdleConnections)

	return "http://" + ln.Addr().String(), client
}

// doRequest sends one request with client; the caller closes the response body.
func doRequest(t *testing.T, client *http.Client, method, url string, body io.Reader) *http.Response {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), method, url, body)
	if err != nil {
		t.Fatalf("failed to create %s request: %v", method, err)
	}

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	return resp
}

func TestChain_RequestIDOnEveryResponse(t *testing.T) {
	discard := slog.New(slog.DiscardHandler)
	ctxEcho := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, api.RequestIDFromContext(r.Context()))
	})
	okURL, okClient := startChainServer(t, discard, map[string]http.Handler{
		api.HealthRoute: api.NewHealthHandler(&stubPinger{}, discard),
		"GET /ctx":      ctxEcho,
	})
	downURL, downClient := startChainServer(t, discard, map[string]http.Handler{
		api.HealthRoute: api.NewHealthHandler(&stubPinger{err: errDatastoreDown}, discard),
	})

	tests := []struct {
		name       string
		client     *http.Client
		method     string
		url        string
		wantStatus int
	}{
		{"health ok", okClient, http.MethodGet, okURL + "/api/v1/health", http.StatusOK},
		{"health unavailable", downClient, http.MethodGet, downURL + "/api/v1/health", http.StatusServiceUnavailable},
		{"unregistered path", okClient, http.MethodGet, okURL + "/nope", http.StatusNotFound},
		{"wrong method", okClient, http.MethodPost, okURL + "/api/v1/health", http.StatusMethodNotAllowed},
	}

	seen := make(map[string]string)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := doRequest(t, tt.client, tt.method, tt.url, http.NoBody)
			defer resp.Body.Close()
			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tt.wantStatus)
			}
			id := resp.Header.Get("X-Request-ID")
			if !uuidV4Pattern.MatchString(id) {
				t.Fatalf("X-Request-ID %q is not a lowercase v4 UUID", id)
			}
			if prev, dup := seen[id]; dup {
				t.Errorf("X-Request-ID %q reused by %q", id, prev)
			}
			seen[id] = tt.name
		})
	}

	t.Run("context matches header", func(t *testing.T) {
		resp := doRequest(t, okClient, http.MethodGet, okURL+"/ctx", http.NoBody)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("failed to read body: %v", err)
		}
		if got, want := string(body), resp.Header.Get("X-Request-ID"); got != want || want == "" {
			t.Errorf("RequestIDFromContext = %q, want header value %q", got, want)
		}
	})
}

// recordHandler is a slog.Handler that sends every record on ch, so tests can
// wait for log entries emitted after the client already has the response.
type recordHandler struct {
	ch chan slog.Record
}

func (h recordHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h recordHandler) Handle(_ context.Context, r slog.Record) error {
	h.ch <- r.Clone()
	return nil
}

func (h recordHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h recordHandler) WithGroup(string) slog.Handler { return h }

// nextRecord waits up to asyncTimeout for the next log record and fails the
// test if none arrives. (t.Context() cannot bound this wait: it is cancelled
// only after the test function returns, just before Cleanup runs.)
func nextRecord(t *testing.T, ch <-chan slog.Record) slog.Record {
	t.Helper()

	select {
	case r := <-ch:
		return r
	case <-time.After(asyncTimeout):
		t.Fatalf("no log record within %v", asyncTimeout)
		return slog.Record{}
	}
}

// recordAttrs returns a record's attributes keyed by name.
func recordAttrs(r slog.Record) map[string]slog.Value {
	attrs := make(map[string]slog.Value, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value
		return true
	})
	return attrs
}

func TestChain_LogsEachRequestOnce(t *testing.T) {
	discard := slog.New(slog.DiscardHandler)
	noop := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})

	okCh := make(chan slog.Record, 256)
	okURL, okClient := startChainServer(t, slog.New(recordHandler{ch: okCh}), map[string]http.Handler{
		api.HealthRoute: api.NewHealthHandler(&stubPinger{}, discard),
		"GET /noop":     noop,
	})
	downCh := make(chan slog.Record, 256)
	downURL, downClient := startChainServer(t, slog.New(recordHandler{ch: downCh}), map[string]http.Handler{
		api.HealthRoute: api.NewHealthHandler(&stubPinger{err: errDatastoreDown}, discard),
	})

	tests := []struct {
		name       string
		client     *http.Client
		method     string
		url        string
		ch         chan slog.Record
		wantPath   string
		wantStatus int
	}{
		{"health ok", okClient, http.MethodGet, okURL + "/api/v1/health?probe=1", okCh, "/api/v1/health", http.StatusOK},
		{"health unavailable", downClient, http.MethodGet, downURL + "/api/v1/health?probe=1", downCh, "/api/v1/health", http.StatusServiceUnavailable},
		{"implicit 200", okClient, http.MethodGet, okURL + "/noop", okCh, "/noop", http.StatusOK},
		{"unregistered path", okClient, http.MethodGet, okURL + "/nope", okCh, "/nope", http.StatusNotFound},
		{"wrong method", okClient, http.MethodPost, okURL + "/api/v1/health", okCh, "/api/v1/health", http.StatusMethodNotAllowed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := doRequest(t, tt.client, tt.method, tt.url, http.NoBody)
			defer resp.Body.Close()
			id := resp.Header.Get("X-Request-ID")

			start, end := nextRecord(t, tt.ch), nextRecord(t, tt.ch)
			if start.Message != "request started" || end.Message != "request completed" {
				t.Fatalf("messages = %q, %q; want \"request started\", \"request completed\"", start.Message, end.Message)
			}
			for _, r := range []slog.Record{start, end} {
				attrs := recordAttrs(r)
				if got := attrs["request_id"].String(); got != id || id == "" {
					t.Errorf("%s: request_id = %q, want X-Request-ID %q", r.Message, got, id)
				}
				if got := attrs["method"].String(); got != tt.method {
					t.Errorf("%s: method = %q, want %q", r.Message, got, tt.method)
				}
				if got := attrs["path"].String(); got != tt.wantPath {
					t.Errorf("%s: path = %q, want %q", r.Message, got, tt.wantPath)
				}
			}
			if got, _ := recordAttrs(end)["status"].Any().(int64); got != int64(resp.StatusCode) || resp.StatusCode != tt.wantStatus {
				t.Errorf("logged status = %d, response status = %d, want %d", got, resp.StatusCode, tt.wantStatus)
			}

			select {
			case r := <-tt.ch:
				t.Errorf("unexpected third log record %q", r.Message)
			default:
			}
		})
	}
}

func TestChain_ConcurrentRequestsIsolated(t *testing.T) {
	const n = 50

	ch := make(chan slog.Record, 2*n)
	baseURL, client := startChainServer(t, slog.New(recordHandler{ch: ch}), map[string]http.Handler{
		"GET /noop": http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
	})

	// wantStatus maps each response's request ID to the status it received.
	var (
		mu         sync.Mutex
		wantStatus = make(map[string]int64, n)
		wg         sync.WaitGroup
	)
	for i := range n {
		path := "/noop"
		if i%2 == 1 {
			path = "/nope"
		}
		wg.Go(func() {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+path, http.NoBody)
			if err != nil {
				t.Errorf("failed to create request: %v", err)
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Errorf("GET %s failed: %v", path, err)
				return
			}
			_ = resp.Body.Close()

			mu.Lock()
			wantStatus[resp.Header.Get("X-Request-ID")] = int64(resp.StatusCode)
			mu.Unlock()
		})
	}
	wg.Wait()

	type pair struct{ starts, ends int }
	got := make(map[string]*pair, n)
	for range 2 * n {
		r := nextRecord(t, ch)
		attrs := recordAttrs(r)
		id := attrs["request_id"].String()
		if got[id] == nil {
			got[id] = &pair{}
		}
		switch r.Message {
		case "request started":
			got[id].starts++
		case "request completed":
			got[id].ends++
			if status, _ := attrs["status"].Any().(int64); status != wantStatus[id] {
				t.Errorf("request %s: logged status %d, response status %d", id, status, wantStatus[id])
			}
		default:
			t.Errorf("unexpected log message %q", r.Message)
		}
	}

	if len(wantStatus) != n || len(got) != n {
		t.Fatalf("got %d response IDs and %d logged IDs, want %d distinct", len(wantStatus), len(got), n)
	}
	for id, p := range got {
		if p.starts != 1 || p.ends != 1 {
			t.Errorf("request %s: %d start and %d completion entries, want 1 each", id, p.starts, p.ends)
		}
	}
}

func TestChain_BodyOverLimitClosesConnection(t *testing.T) {
	type readResult struct {
		n   int64
		err error
	}
	results := make(chan readResult, 1)
	baseURL, client := startChainServer(t, slog.New(slog.DiscardHandler), map[string]http.Handler{
		"POST /read-body": http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			n, err := io.Copy(io.Discard, r.Body)
			results <- readResult{n: n, err: err}
		}),
	})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+"/read-body",
		io.LimitReader(zeroReader{}, bodyLimitBytes+1))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.ContentLength = bodyLimitBytes + 1

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST over-limit body failed: %v", err)
	}
	defer resp.Body.Close()

	var got readResult
	select {
	case got = <-results:
	case <-time.After(asyncTimeout):
		t.Fatalf("handler did not report its body read within %v", asyncTimeout)
	}
	var maxErr *http.MaxBytesError
	if !errors.As(got.err, &maxErr) {
		t.Errorf("read error = %v, want *http.MaxBytesError", got.err)
	}
	if got.n > bodyLimitBytes {
		t.Errorf("handler read %d bytes, want at most %d", got.n, bodyLimitBytes)
	}
	if !resp.Close {
		t.Error("response does not close the connection (want Connection: close)")
	}
}

func TestChain_HealthBehaviorUnchanged(t *testing.T) {
	discard := slog.New(slog.DiscardHandler)
	okURL, okClient := startChainServer(t, discard, map[string]http.Handler{
		api.HealthRoute: api.NewHealthHandler(&stubPinger{}, discard),
	})
	downURL, downClient := startChainServer(t, discard, map[string]http.Handler{
		api.HealthRoute: api.NewHealthHandler(&stubPinger{err: errDatastoreDown}, discard),
	})

	tests := []struct {
		name       string
		client     *http.Client
		method     string
		url        string
		wantStatus int
		wantBody   string // expected HealthResponse.Status; "" means no JSON body check
	}{
		{"datastore reachable", okClient, http.MethodGet, okURL + "/api/v1/health", http.StatusOK, "ok"},
		{"datastore unreachable", downClient, http.MethodGet, downURL + "/api/v1/health", http.StatusServiceUnavailable, "unavailable"},
		{"unregistered path", okClient, http.MethodGet, okURL + "/nope", http.StatusNotFound, ""},
		{"wrong method", okClient, http.MethodPost, okURL + "/api/v1/health", http.StatusMethodNotAllowed, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := doRequest(t, tt.client, tt.method, tt.url, http.NoBody)
			defer resp.Body.Close()

			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tt.wantStatus)
			}
			if id := resp.Header.Get("X-Request-ID"); !uuidV4Pattern.MatchString(id) {
				t.Errorf("X-Request-ID %q is not a lowercase v4 UUID", id)
			}

			switch {
			case tt.wantBody != "":
				if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
					t.Errorf("Content-Type = %q, want application/json", ct)
				}
				var body api.HealthResponse
				if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
					t.Fatalf("failed to decode body: %v", err)
				}
				if body.Status != tt.wantBody {
					t.Errorf("body status = %q, want %q", body.Status, tt.wantBody)
				}
			case tt.wantStatus == http.StatusMethodNotAllowed:
				if allow := resp.Header.Get("Allow"); !strings.Contains(allow, http.MethodGet) {
					t.Errorf("Allow = %q, want it to contain GET", allow)
				}
			}
		})
	}
}

func TestChain_IgnoresClientRequestID(t *testing.T) {
	const spoofed = "spoofed-client-id"

	ch := make(chan slog.Record, 8)
	baseURL, client := startChainServer(t, slog.New(recordHandler{ch: ch}), map[string]http.Handler{
		api.HealthRoute: api.NewHealthHandler(&stubPinger{}, slog.New(slog.DiscardHandler)),
	})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/api/v1/health", http.NoBody)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("X-Request-ID", spoofed)

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET health failed: %v", err)
	}
	defer resp.Body.Close()

	id := resp.Header.Get("X-Request-ID")
	if !uuidV4Pattern.MatchString(id) || id == spoofed {
		t.Fatalf("X-Request-ID = %q, want a fresh v4 UUID, not the Client-supplied value", id)
	}

	for range 2 {
		r := nextRecord(t, ch)
		for key, v := range recordAttrs(r) {
			if strings.Contains(v.String(), spoofed) {
				t.Errorf("%s: attribute %s = %q contains the Client-supplied ID", r.Message, key, v.String())
			}
		}
		if got := recordAttrs(r)["request_id"].String(); got != id {
			t.Errorf("%s: request_id = %q, want X-Request-ID %q", r.Message, got, id)
		}
	}
}
