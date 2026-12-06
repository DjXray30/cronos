package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"cronos/internal/workflow"
)

const validBody = `{"tasks":[{"id":"A","payload":{"url":"x"}},{"id":"B","prerequisites":["A"]}]}`

// errDatastoreDown stands in for a Datastore failure returned by the service.
var errDatastoreDown = errors.New("datastore down: secret detail")

// errUploadAborted stands in for a Client that aborts its upload mid-body.
var errUploadAborted = errors.New("upload aborted")

// failingReader yields a little of a valid body, then fails with errUploadAborted.
type failingReader struct {
	sent bool
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.sent {
		return 0, errUploadAborted
	}
	r.sent = true
	return copy(p, `{"tasks":[`), nil
}

// fakeSubmitter records its calls and returns a scripted outcome.
type fakeSubmitter struct {
	wf      workflow.Workflow
	created bool
	err     error
	calls   int
	in      workflow.NewWorkflow
}

func (s *fakeSubmitter) Submit(_ context.Context, in workflow.NewWorkflow) (workflow.Workflow, bool, error) {
	s.calls++
	s.in = in
	return s.wf, s.created, s.err
}

// logCapture is a JSON log sink whose records can be read back.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, err := c.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("log capture: %w", err)
	}
	return n, nil
}

func (c *logCapture) records(t *testing.T) []map[string]any {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(c.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

func newLogCapture() (*logCapture, *slog.Logger) {
	c := &logCapture{}
	return c, slog.New(slog.NewJSONHandler(c, nil))
}

// newSubmitRequest builds a POST with an optional Idempotency-Key.
func newSubmitRequest(t *testing.T, key string, body io.Reader) *http.Request {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/workflows", body)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	return req
}

// serveChain sends req through the middleware chain and the handler.
func serveChain(h http.Handler, logger *slog.Logger, req *http.Request) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	mux.Handle(SubmitWorkflowRoute, h)
	rec := httptest.NewRecorder()
	wrapMiddleware(mux, logger).ServeHTTP(rec, req)
	return rec
}

func decodeBody[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode body %q: %v", rec.Body.String(), err)
	}
	return v
}

func assertEnvelope(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) ErrorResponse {
	t.Helper()
	if rec.Code != status {
		t.Errorf("status = %d, want %d; body %s", rec.Code, status, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	env := decodeBody[ErrorResponse](t, rec)
	if env.ErrorCode != code {
		t.Errorf("error_code = %q, want %q (message %q)", env.ErrorCode, code, env.Message)
	}
	if env.Details == nil || len(env.Details) != 0 {
		t.Errorf("details = %v, want {}", env.Details)
	}
	return env
}

// --- US-1 ---

func TestWorkflowHandler_Created(t *testing.T) {
	wf := sampleWorkflow()
	sub := &fakeSubmitter{wf: wf, created: true}
	rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler),
		newSubmitRequest(t, strings.ToUpper(validKey), strings.NewReader(validBody)))

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	if loc := rec.Header().Get("Location"); loc != "/api/v1/workflows/"+wf.ID {
		t.Errorf("Location = %q", loc)
	}
	got := decodeBody[WorkflowResponse](t, rec)
	if want := newWorkflowResponse(wf); got.ID != want.ID || len(got.Tasks) != 2 || got.Tasks[0].State != "Eligible" {
		t.Errorf("body = %+v, want %+v", got, want)
	}
	if sub.calls != 1 || sub.in.IdempotencyKey != validKey || len(sub.in.Tasks) != 2 || sub.in.Tasks[1].Prerequisites[0] != "A" {
		t.Errorf("submitter got %d calls with %+v, want the lowercased key and decoded Tasks", sub.calls, sub.in)
	}
}

func TestWorkflowHandler_InternalErrorLoggedOnce(t *testing.T) {
	logs, logger := newLogCapture()
	sub := &fakeSubmitter{err: fmt.Errorf("workflow service: submit: %w", errDatastoreDown)}
	rec := serveChain(NewWorkflowHandler(sub, logger), logger, newSubmitRequest(t, validKey, strings.NewReader(validBody)))

	env := assertEnvelope(t, rec, http.StatusInternalServerError, "internal-error")
	if env.Message != msgOutcomeUnknown {
		t.Errorf("message = %q, want the fixed generic message", env.Message)
	}
	if strings.Contains(rec.Body.String(), "secret detail") {
		t.Errorf("body %s exposes the cause", rec.Body.String())
	}
	requestID := rec.Header().Get(requestIDHeader)
	var errorEntries []map[string]any
	for _, r := range logs.records(t) {
		if r["level"] == "ERROR" {
			errorEntries = append(errorEntries, r)
		}
	}
	if len(errorEntries) != 1 {
		t.Fatalf("error entries = %v, want exactly 1", errorEntries)
	}
	e := errorEntries[0]
	if e["msg"] != "workflow submission failed" || e["request_id"] != requestID || requestID == "" {
		t.Errorf("error entry = %v, want msg and request_id %q", e, requestID)
	}
	if cause, _ := e["error"].(string); !strings.Contains(cause, "secret detail") {
		t.Errorf("error entry %v does not carry the cause", e)
	}
}

// --- US-2 ---

func TestWorkflowHandler_Existing(t *testing.T) {
	wf := sampleWorkflow()
	sub := &fakeSubmitter{wf: wf, created: false}
	rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler),
		newSubmitRequest(t, "123E4567-E89B-42D3-A456-426614174000", strings.NewReader(validBody)))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	if loc := rec.Header().Get("Location"); loc != "" {
		t.Errorf("Location = %q, want none", loc)
	}
	if got := decodeBody[WorkflowResponse](t, rec); got.ID != wf.ID || len(got.Tasks) != 2 {
		t.Errorf("body = %+v", got)
	}
	if sub.in.IdempotencyKey != validKey {
		t.Errorf("key = %q, want lowercased %q", sub.in.IdempotencyKey, validKey)
	}
}

// --- US-3 ---

// validationError builds an error that, like the service's *workflow.ValidationError, is a
// *workflow.ValidationError and matches kind with errors.Is.
func validationError(reason string, kind error) error {
	return fmt.Errorf("%w%w", &workflow.ValidationError{Reason: reason}, kind)
}

func TestWorkflowHandler_ValidationMapping(t *testing.T) {
	tests := []struct {
		kind error
		code string
	}{
		{kind: workflow.ErrCycleDetected, code: "cycle-detected"},
		{kind: workflow.ErrInvalidGraph, code: "invalid-graph"},
		{kind: workflow.ErrMaxNodeCountExceeded, code: "invalid-graph"},
		{kind: workflow.ErrMaxDepthExceeded, code: "invalid-graph"},
		{kind: workflow.ErrPayloadTooLarge, code: "bad-request"},
		{kind: workflow.ErrInvalidInput, code: "bad-request"},
	}
	for _, tt := range tests {
		t.Run(tt.kind.Error(), func(t *testing.T) {
			reason := `task "A": ` + tt.kind.Error()
			sub := &fakeSubmitter{err: validationError(reason, tt.kind)}
			rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler),
				newSubmitRequest(t, validKey, strings.NewReader(validBody)))

			env := assertEnvelope(t, rec, http.StatusBadRequest, tt.code)
			if env.Message != reason {
				t.Errorf("message = %q, want %q", env.Message, reason)
			}
		})
	}
}

func TestWorkflowHandler_KindlessValidationErrorIsBadRequest(t *testing.T) {
	// A *workflow.ValidationError built without a kind is still a 400 (bad-request), never a 500.
	sub := &fakeSubmitter{err: &workflow.ValidationError{Reason: "x"}}
	rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler),
		newSubmitRequest(t, validKey, strings.NewReader(validBody)))
	assertEnvelope(t, rec, http.StatusBadRequest, "bad-request")
}

func TestWorkflowHandler_MalformedRequestsNeverReachSubmitter(t *testing.T) {
	tests := []struct {
		name   string
		header []string
		body   string
		want   string
	}{
		{name: "missing header", body: validBody, want: "Idempotency-Key header is required"},
		{name: "two headers", header: []string{validKey, validKey}, body: validBody, want: "Idempotency-Key header must appear once"},
		{name: "braced key", header: []string{"{" + validKey + "}"}, body: validBody, want: "Idempotency-Key header must be a UUID in the 36-character hyphenated form"},
		{name: "empty body", header: []string{validKey}, body: ``, want: "request body is empty"},
		{name: "not JSON", header: []string{validKey}, body: `nope`, want: "request body is not valid JSON"},
		{name: "unknown field", header: []string{validKey}, body: `{"tasks":[{"id":"A","name":"load-test"}]}`, want: `unknown field "name" in task at index 0`},
		{name: "repeated tasks", header: []string{validKey}, body: `{"tasks":[],"tasks":[]}`, want: `repeated field "tasks"`},
		{name: "invalid UTF-8", header: []string{validKey}, body: "{\"tasks\":[{\"id\":\"a\xffb\"}]}", want: "request body is not valid UTF-8"},
		{name: "surrogate in id", header: []string{validKey}, body: `{"tasks":[{"id":"\ud800"}]}`, want: `task at index 0: field "id" contains an unpaired UTF-16 surrogate escape`},
		{name: "trailing data", header: []string{validKey}, body: validBody + `{}`, want: "request body has data after the top-level JSON object"},
		{name: "deep payload", header: []string{validKey}, body: `{"tasks":[{"id":"A","payload":` + nested(9_998, "") + `}]}`, want: "task at index 0: payload is nested more than 10000 levels deep, counted from the top-level object"},
		{
			name: "long unknown field is capped", header: []string{validKey},
			body: `{"tasks":[{"id":"A","` + strings.Repeat("n", 100) + `":1}]}`,
			want: `unknown field "` + strings.Repeat("n", 64) + `…" in task at index 0`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sub := &fakeSubmitter{created: true}
			req := newSubmitRequest(t, "", strings.NewReader(tt.body))
			for _, v := range tt.header {
				req.Header.Add("Idempotency-Key", v)
			}
			rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler), req)

			env := assertEnvelope(t, rec, http.StatusBadRequest, "bad-request")
			if env.Message != tt.want {
				t.Errorf("message = %q, want %q", env.Message, tt.want)
			}
			if sub.calls != 0 {
				t.Errorf("submitter called %d times, want 0", sub.calls)
			}
		})
	}
}

// TestWorkflowHandler_UnreadableBody covers R-05 step 3.2: a read error other than the cap is
// reported before the header, on both the buffered and the drained path.
func TestWorkflowHandler_UnreadableBody(t *testing.T) {
	for name, key := range map[string]string{"valid header (buffered)": validKey, "missing header (drained)": ""} {
		t.Run(name, func(t *testing.T) {
			sub := &fakeSubmitter{created: true}
			rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler),
				newSubmitRequest(t, key, &failingReader{}))

			env := assertEnvelope(t, rec, http.StatusBadRequest, "bad-request")
			if env.Message != "request body could not be read" {
				t.Errorf("message = %q, want %q", env.Message, "request body could not be read")
			}
			if sub.calls != 0 {
				t.Errorf("submitter called %d times, want 0", sub.calls)
			}
		})
	}
}

func TestWorkflowHandler_HeaderReportedBeforeBody(t *testing.T) {
	sub := &fakeSubmitter{}
	rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler),
		newSubmitRequest(t, "", strings.NewReader(`not json`)))

	env := assertEnvelope(t, rec, http.StatusBadRequest, "bad-request")
	if env.Message != "Idempotency-Key header is required" {
		t.Errorf("message = %q, want the header message", env.Message)
	}
}

func TestWorkflowHandler_LongIdentifiersCapped(t *testing.T) {
	long := strings.Repeat("x", 1<<20)
	reason := "task " + strconv.Quote(long) + " depends on unknown task " + strconv.Quote(long+"y") + ": invalid graph"
	sub := &fakeSubmitter{err: validationError(reason, workflow.ErrCycleDetected)}
	rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler),
		newSubmitRequest(t, validKey, strings.NewReader(validBody)))

	env := assertEnvelope(t, rec, http.StatusBadRequest, "cycle-detected")
	cut := `"` + strings.Repeat("x", 64) + `…"`
	if want := "task " + cut + " depends on unknown task " + cut + ": invalid graph"; env.Message != want {
		t.Errorf("message = %.200q, want %q", env.Message, want)
	}
	if n := rec.Body.Len(); n >= 1024 {
		t.Errorf("response body = %d bytes, want under 1 KiB", n)
	}
}

// --- US-4 ---

func TestWorkflowHandler_MiddlewareAppliesToEveryOutcome(t *testing.T) {
	tests := []struct {
		name   string
		sub    *fakeSubmitter
		key    string
		status int
	}{
		{name: "201", sub: &fakeSubmitter{wf: sampleWorkflow(), created: true}, key: validKey, status: http.StatusCreated},
		{name: "400", sub: &fakeSubmitter{}, key: "", status: http.StatusBadRequest},
		{name: "500", sub: &fakeSubmitter{err: errDatastoreDown}, key: validKey, status: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs, logger := newLogCapture()
			rec := serveChain(NewWorkflowHandler(tt.sub, logger), logger, newSubmitRequest(t, tt.key, strings.NewReader(validBody)))

			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d", rec.Code, tt.status)
			}
			id := rec.Header().Get(requestIDHeader)
			if id == "" {
				t.Fatal("no X-Request-ID header")
			}
			var started, completed bool
			for _, r := range logs.records(t) {
				if r["request_id"] != id || r["path"] != "/api/v1/workflows" || r["method"] != http.MethodPost {
					continue
				}
				switch r["msg"] {
				case "request started":
					started = true
				case "request completed":
					completed = r["status"] == float64(tt.status)
				}
			}
			if !started || !completed {
				t.Errorf("request started = %v, request completed with %d = %v; logs %v", started, tt.status, completed, logs.records(t))
			}
		})
	}
}

// overCapBody streams maxRequestBodyBytes+1 bytes without holding them in memory.
func overCapBody() io.Reader {
	return io.LimitReader(repeatReader{}, maxRequestBodyBytes+1)
}

// repeatReader yields an endless stream of 'x' bytes.
type repeatReader struct{}

var repeatBlock = bytes.Repeat([]byte("x"), 32<<10)

func (repeatReader) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		n += copy(p[n:], repeatBlock)
	}
	return n, nil
}

func assertOverCap(t *testing.T, key string) {
	t.Helper()
	sub := &fakeSubmitter{created: true}
	rec := serveChain(NewWorkflowHandler(sub, slog.New(slog.DiscardHandler)), slog.New(slog.DiscardHandler),
		newSubmitRequest(t, key, overCapBody()))

	env := assertEnvelope(t, rec, http.StatusRequestEntityTooLarge, "bad-request")
	if env.Message != "request body exceeds 268435456 bytes" {
		t.Errorf("message = %q", env.Message)
	}
	if sub.calls != 0 {
		t.Errorf("submitter called %d times, want 0", sub.calls)
	}
}

func TestWorkflowHandler_OverCap_ValidHeader_BuffersToCap(t *testing.T) {
	if testing.Short() {
		t.Skip("buffers 256 MiB; runs without -short (CI integration job)")
	}
	assertOverCap(t, validKey)
}

func TestWorkflowHandler_OverCap_MissingHeader(t *testing.T) {
	assertOverCap(t, "")
}

func TestWorkflowHandler_OverCap_MalformedHeader(t *testing.T) {
	assertOverCap(t, "not-a-uuid")
}

func TestWorkflowRoute_OtherMethodsAndPaths(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle(SubmitWorkflowRoute, NewWorkflowHandler(&fakeSubmitter{}, slog.New(slog.DiscardHandler)))
	tests := []struct {
		method, path string
		status       int
	}{
		{method: http.MethodGet, path: "/api/v1/workflows/123", status: http.StatusNotFound},
		{method: http.MethodGet, path: "/api/v1/workflows", status: http.StatusMethodNotAllowed},
		{method: http.MethodPut, path: "/api/v1/workflows", status: http.StatusMethodNotAllowed},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, http.NoBody))

			if rec.Code != tt.status {
				t.Errorf("status = %d, want %d", rec.Code, tt.status)
			}
			if tt.status == http.StatusMethodNotAllowed && !strings.Contains(rec.Header().Get("Allow"), http.MethodPost) {
				t.Errorf("Allow = %q, want it to list POST", rec.Header().Get("Allow"))
			}
			if strings.Contains(rec.Body.String(), "error_code") {
				t.Errorf("body %q is the error envelope, want the router's plain text", rec.Body.String())
			}
		})
	}
}
