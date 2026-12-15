package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"cronos/internal/logging"
	"cronos/internal/tracing"
	"cronos/internal/workflow"
)

// ---------------------------------------------------------------------------
// TC-164 (API half): every entry an API request writes carries its request span's trace_id and
// span_id (S-25 FR-006). The logger is logging.New over a buffer parsed line by line, not
// recordHandler, whose WithAttrs discards the attributes the correlating handler binds.
// ---------------------------------------------------------------------------

// syncBuffer is a goroutine-safe bytes.Buffer for a captured slog handler.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p) //nolint:wrapcheck // test helper
}

// entries parses every captured JSON line.
func (b *syncBuffer) entries(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(b.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line is not JSON: %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

// errPingFailed is the failing pinger's error.
var errPingFailed = errors.New("ping failed")

// failingPinger is an unhealthy Datastore.
type failingPinger struct{}

func (failingPinger) PingContext(context.Context) error { return errPingFailed }

// loggedChain is the real middleware chain over the production handlers, logging through
// logging.New into buf and recording spans into rec.
type loggedChain struct {
	handler http.Handler
	buf     *syncBuffer
	rec     interface {
		Ended() []sdktrace.ReadOnlySpan
	}
}

// chainDeps are the fakes behind one loggedChain.
type chainDeps struct {
	pinger    Pinger
	submitter WorkflowSubmitter
	reader    WorkflowReader
}

func newLoggedChain(t *testing.T, deps chainDeps) *loggedChain {
	t.Helper()
	buf := &syncBuffer{}
	logger, err := logging.New(buf, "debug", "json")
	if err != nil {
		t.Fatal(err)
	}
	tracer, rec := newRecorderTracer(t)
	if deps.pinger == nil {
		deps.pinger = okPinger{}
	}
	if deps.submitter == nil {
		deps.submitter = &fakeSubmitter{wf: fullyPopulatedWorkflow(), created: true}
	}
	if deps.reader == nil {
		deps.reader = &fakeWorkflowReader{wf: fullyPopulatedWorkflow()}
	}
	mux := http.NewServeMux()
	mux.Handle(HealthRoute, NewHealthHandler(deps.pinger, logger))
	mux.Handle(SubmitWorkflowRoute, NewWorkflowHandler(TraceSubmissions(deps.submitter, tracer), logger))
	mux.Handle(GetWorkflowRoute, NewGetWorkflowHandler(deps.reader, nil, logger))
	return &loggedChain{handler: wrapMiddleware(mux, logger, tracer), buf: buf, rec: rec}
}

// serverSpans returns the ended server spans.
func (c *loggedChain) serverSpans() []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range c.rec.Ended() {
		if s.SpanKind() == trace.SpanKindServer {
			out = append(out, s)
		}
	}
	return out
}

// assertAllCorrelated requires exactly one server span and every captured entry to carry its IDs,
// and the entries to include every message in want.
func (c *loggedChain) assertAllCorrelated(t *testing.T, want ...string) {
	t.Helper()
	spans := c.serverSpans()
	if len(spans) != 1 {
		t.Fatalf("%d server spans, want 1", len(spans))
	}
	sc := spans[0].SpanContext()
	entries := c.buf.entries(t)
	seen := map[string]bool{}
	for _, e := range entries {
		msg, _ := e["msg"].(string)
		seen[msg] = true
		if e["trace_id"] != sc.TraceID().String() || e["span_id"] != sc.SpanID().String() {
			t.Errorf("%q trace_id=%v span_id=%v, want %s/%s", msg, e["trace_id"], e["span_id"], sc.TraceID(), sc.SpanID())
		}
	}
	for _, msg := range append([]string{"request started", "request completed"}, want...) {
		if !seen[msg] {
			t.Errorf("no %q entry in %v", msg, entries)
		}
	}
}

// errResponseWrite is the failing writer's error.
var errResponseWrite = errors.New("response write failed")

// brokenWriter is a ResponseWriter whose Write always fails.
type brokenWriter struct{ header http.Header }

func (w *brokenWriter) Header() http.Header     { return w.header }
func (*brokenWriter) Write([]byte) (int, error) { return 0, errResponseWrite }
func (*brokenWriter) WriteHeader(int)           {}

// failingWriter returns a ResponseWriter whose every Write fails.
func failingWriter() http.ResponseWriter { return &brokenWriter{header: http.Header{}} }

const statusPath = "/api/v1/workflows/0b7e5d3a-6f2c-4b8e-9d1a-2c3e4f5a6b7c"

func TestLogCorrelation_RequestEntries(t *testing.T) {
	cases := []struct {
		name   string
		deps   chainDeps
		writer func() http.ResponseWriter
		req    func(t *testing.T) *http.Request
		want   []string
	}{
		{
			name: "health ping failed",
			deps: chainDeps{pinger: failingPinger{}},
			req:  func(t *testing.T) *http.Request { t.Helper(); return newReq(t, http.MethodGet, "/api/v1/health", nil) },
			want: []string{"health check: datastore ping failed"},
		},
		{
			name:   "health 503 encode failed",
			deps:   chainDeps{pinger: failingPinger{}},
			writer: failingWriter,
			req:    func(t *testing.T) *http.Request { t.Helper(); return newReq(t, http.MethodGet, "/api/v1/health", nil) },
			want:   []string{"health check: datastore ping failed", "health check: failed to encode 503 response"},
		},
		{
			name:   "health 200 encode failed",
			writer: failingWriter,
			req:    func(t *testing.T) *http.Request { t.Helper(); return newReq(t, http.MethodGet, "/api/v1/health", nil) },
			want:   []string{"health check: failed to encode 200 response"},
		},
		{
			name: "submission failed",
			deps: chainDeps{submitter: &fakeSubmitter{err: errDatastoreDown}},
			req: func(t *testing.T) *http.Request {
				t.Helper()
				return newSubmitRequest(t, validKey, strings.NewReader(validBody))
			},
			want: []string{"workflow submission failed"},
		},
		{
			name: "query failed",
			deps: chainDeps{reader: &fakeWorkflowReader{err: errDatastoreDown}},
			req:  func(t *testing.T) *http.Request { t.Helper(); return newReq(t, http.MethodGet, statusPath, nil) },
			want: []string{"workflow query failed"},
		},
		{
			name:   "query response encode failed",
			writer: failingWriter,
			req:    func(t *testing.T) *http.Request { t.Helper(); return newReq(t, http.MethodGet, statusPath, nil) },
			want:   []string{"workflow response: failed to encode"},
		},
		{
			name:   "error response encode failed",
			writer: failingWriter,
			req: func(t *testing.T) *http.Request {
				t.Helper()
				return newSubmitRequest(t, validKey, strings.NewReader(`{"tasks":`))
			},
			want: []string{"workflow response: failed to encode"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newLoggedChain(t, tc.deps)
			w := http.ResponseWriter(httptest.NewRecorder())
			if tc.writer != nil {
				w = tc.writer()
			}
			c.handler.ServeHTTP(w, tc.req(t))
			c.assertAllCorrelated(t, tc.want...)
		})
	}
}

// A read abandoned because the request ended logs its warning inside the request span.
func TestLogCorrelation_QueryAbandoned(t *testing.T) {
	reader := &fakeWorkflowReader{entered: make(chan struct{})}
	c := newLoggedChain(t, chainDeps{reader: reader})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, statusPath, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.handler.ServeHTTP(httptest.NewRecorder(), req)
	}()
	<-reader.entered
	cancel()
	<-done
	c.assertAllCorrelated(t, "workflow query abandoned")
}

// A 201 submission logs its request entries with the server request span's IDs, not the
// workflow submission span's, which is in the Workflow trace and only links to the request.
func TestLogCorrelation_SubmissionUsesRequestSpan(t *testing.T) {
	c := newLoggedChain(t, chainDeps{})
	resp := httptest.NewRecorder()
	c.handler.ServeHTTP(resp, newSubmitRequest(t, validKey, strings.NewReader(validBody)))
	if resp.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", resp.Code)
	}
	c.assertAllCorrelated(t)

	var submission sdktrace.ReadOnlySpan
	for _, s := range c.rec.Ended() {
		if s.Name() == tracing.SpanWorkflowSubmission {
			submission = s
		}
	}
	if submission == nil {
		t.Fatal("no workflow submission span")
	}
	server := c.serverSpans()[0].SpanContext()
	if links := submission.Links(); len(links) != 1 || !links[0].SpanContext.Equal(server) {
		t.Errorf("submission links = %v, want the request span", links)
	}
	for _, e := range c.buf.entries(t) {
		if e["span_id"] == submission.SpanContext().SpanID().String() || e["trace_id"] == submission.SpanContext().TraceID().String() {
			t.Errorf("%v carries the submission span's IDs", e)
		}
	}
}

// FR-002: an entry on a context with no span carries neither field.
func TestLogCorrelation_UntracedControl(t *testing.T) {
	buf := &syncBuffer{}
	logger, err := logging.New(buf, "debug", "json")
	if err != nil {
		t.Fatal(err)
	}
	logger.InfoContext(t.Context(), "untraced")
	for _, e := range buf.entries(t) {
		if _, ok := e["trace_id"]; ok {
			t.Errorf("untraced entry has trace_id: %v", e)
		}
		if _, ok := e["span_id"]; ok {
			t.Errorf("untraced entry has span_id: %v", e)
		}
	}
}

// overlapReader holds each GetByID until both concurrent requests are inside it.
type overlapReader struct {
	wg sync.WaitGroup
}

func (r *overlapReader) GetByID(context.Context, workflow.DatastoreHandle, string) (workflow.Workflow, error) {
	r.wg.Done()
	r.wg.Wait()
	return fullyPopulatedWorkflow(), nil
}

// Two overlapping requests never carry each other's span_id.
func TestLogCorrelation_ConcurrentRequests(t *testing.T) {
	reader := &overlapReader{}
	reader.wg.Add(2)
	c := newLoggedChain(t, chainDeps{reader: reader})
	var done sync.WaitGroup
	for range 2 {
		done.Go(func() { c.handler.ServeHTTP(httptest.NewRecorder(), newReq(t, http.MethodGet, statusPath, nil)) })
	}
	done.Wait()

	spans := c.serverSpans()
	if len(spans) != 2 {
		t.Fatalf("%d server spans, want 2", len(spans))
	}
	valid := map[string]bool{}
	for _, s := range spans {
		valid[s.SpanContext().SpanID().String()] = true
	}
	byRequest := map[any]map[any]bool{}
	for _, e := range c.buf.entries(t) {
		if sid, _ := e["span_id"].(string); !valid[sid] {
			t.Errorf("entry %v carries no request span", e)
		}
		if byRequest[e["request_id"]] == nil {
			byRequest[e["request_id"]] = map[any]bool{}
		}
		byRequest[e["request_id"]][e["span_id"]] = true
	}
	if len(byRequest) != 2 {
		t.Fatalf("%d request IDs, want 2", len(byRequest))
	}
	for id, ids := range byRequest {
		if len(ids) != 1 {
			t.Errorf("request %v entries carry span IDs %v, want one", id, ids)
		}
	}
	first, second := spans[0].SpanContext().SpanID(), spans[1].SpanContext().SpanID()
	if first == second {
		t.Error("both requests share one span ID")
	}
}
