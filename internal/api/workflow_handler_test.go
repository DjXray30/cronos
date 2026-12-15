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
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"cronos/internal/task"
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
	wrapMiddleware(mux, logger, noopTracer()).ServeHTTP(rec, req)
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

// --- S-11: GET /api/v1/workflows/{id} ---

// statusID is a stored Workflow's identifier in canonical lowercase form.
const statusID = "6f1c2e0a-8c1b-4f7e-9a8e-2d5b9c0e4f11"

// leaseSecret is a Lease token value that must never appear in a status response.
const leaseSecret = "lease-secret-xyz"

// fakeWorkflowReader records GetByID calls and returns a scripted outcome. errFn, when set, builds
// the error from the request context and id. entered, when set, switches it to blocking mode: it
// closes entered, waits for the request context to end and returns the wrapped context error.
type fakeWorkflowReader struct {
	mu      sync.Mutex
	calls   int
	lastID  string
	wf      workflow.Workflow
	err     error
	errFn   func(ctx context.Context, id string) error
	entered chan struct{}
}

func (f *fakeWorkflowReader) GetByID(ctx context.Context, _ workflow.DatastoreHandle, id string) (workflow.Workflow, error) {
	f.mu.Lock()
	f.calls++
	f.lastID = id
	f.mu.Unlock()
	switch {
	case f.entered != nil:
		close(f.entered)
		<-ctx.Done()
		return workflow.Workflow{}, fmt.Errorf("workflow store: get by id: %w", ctx.Err())
	case f.errFn != nil:
		return workflow.Workflow{}, f.errFn(ctx, id)
	case f.err != nil:
		return workflow.Workflow{}, f.err
	}
	return f.wf, nil
}

// called returns the number of GetByID calls and the id of the last one.
func (f *fakeWorkflowReader) called() (calls int, lastID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.lastID
}

// newStatusChain is the two-route counterpart of serveChain: both Workflow routes on one mux,
// behind the production middleware, as runAPI wires them.
func newStatusChain(reader WorkflowReader, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(SubmitWorkflowRoute, NewWorkflowHandler(&fakeSubmitter{}, logger))
	mux.Handle(GetWorkflowRoute, NewGetWorkflowHandler(reader, nil, logger))
	return wrapMiddleware(mux, logger, noopTracer())
}

// recordsAtLevel returns the captured log records at level ("WARN", "ERROR", ...), in order.
func recordsAtLevel(t *testing.T, logs *logCapture, level string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, r := range logs.records(t) {
		if r["level"] == level {
			out = append(out, r)
		}
	}
	return out
}

// countLevel counts the captured log records at level.
func countLevel(t *testing.T, logs *logCapture, level string) int {
	t.Helper()
	return len(recordsAtLevel(t, logs, level))
}

// fullyPopulatedWorkflow is a Workflow whose Tasks set every task.Task field to a non-zero value,
// so any internal field that leaked into a response would show up as an extra key or value.
func fullyPopulatedWorkflow() workflow.Workflow {
	at := time.Date(2026, 12, 7, 9, 30, 0, 0, time.UTC)
	later := at.Add(time.Minute)
	newTask := func(id, name string, state task.State) task.Task {
		worker, token := "worker-9", leaseSecret
		expires, next := later, later.Add(time.Hour)
		return task.Task{
			ID: id, WorkflowID: statusID, Name: name, State: state,
			Payload: json.RawMessage(`{"input":"payload-secret"}`), ResultPayload: json.RawMessage(`{"out":"result"}`),
			WorkerID: &worker, LeaseToken: &token, ExpiresAt: &expires, NextEligibleAt: &next,
			AttemptCount: 2, CreatedAt: at, UpdatedAt: later,
		}
	}
	return workflow.Workflow{
		ID: statusID, IdempotencyKey: validKey, Status: workflow.StatusPending, CreatedAt: at, UpdatedAt: later,
		Tasks: []task.Task{
			newTask("0b7e0000-0000-4000-8000-000000000011", "A", task.StateEligible),
			newTask("0b7e0000-0000-4000-8000-000000000012", "B", task.StateClaimed),
			newTask("0b7e0000-0000-4000-8000-000000000013", "C", task.StateFailed),
		},
	}
}

// getStatus sends one request through chain and returns the recorder.
func getStatus(t *testing.T, chain http.Handler, method, target string, body io.Reader) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	chain.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, target, body))
	return rec
}

// keySet returns the member names of a JSON object.
func keySet[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

var (
	workflowStatusKeys = []string{"created_at", "id", "idempotency_key", "status", "tasks", "updated_at"}
	taskStatusKeys     = []string{"attempt_count", "created_at", "id", "name", "state", "updated_at"}
)

// assertStatusMemberSet checks the FR-006 member set of a 200 body. withResult lists, by Task
// index, whether result_payload must be present.
func assertStatusMemberSet(t *testing.T, body []byte, withResult []bool) {
	t.Helper()
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	if got := keySet(top); !slices.Equal(got, workflowStatusKeys) {
		t.Errorf("Workflow keys = %v, want %v", got, workflowStatusKeys)
	}
	var tasks []map[string]json.RawMessage
	if err := json.Unmarshal(top["tasks"], &tasks); err != nil {
		t.Fatalf("decode tasks %s: %v", top["tasks"], err)
	}
	if len(tasks) != len(withResult) {
		t.Fatalf("tasks = %d, want %d", len(tasks), len(withResult))
	}
	for i, tk := range tasks {
		want := slices.Clone(taskStatusKeys)
		if withResult[i] {
			want = append(want, "result_payload")
			slices.Sort(want)
		}
		if got := keySet(tk); !slices.Equal(got, want) {
			t.Errorf("task %d keys = %v, want %v", i, got, want)
		}
	}
	for _, secret := range []string{leaseSecret, "worker-9", "payload-secret"} {
		if strings.Contains(string(body), secret) {
			t.Errorf("body %s contains internal value %q", body, secret)
		}
	}
}

func TestGetWorkflow_Found(t *testing.T) {
	logs, logger := newLogCapture()
	wf := sampleWorkflow()
	reader := &fakeWorkflowReader{wf: wf}
	rec := getStatus(t, newStatusChain(reader, logger), http.MethodGet, "/api/v1/workflows/"+wf.ID, http.NoBody)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	if rec.Header().Get(requestIDHeader) == "" {
		t.Error("no X-Request-ID header")
	}
	want, err := json.Marshal(newWorkflowStatusResponse(wf))
	if err != nil {
		t.Fatal(err)
	}
	if got := bytes.TrimSpace(rec.Body.Bytes()); !bytes.Equal(got, want) {
		t.Errorf("body = %s, want %s", got, want)
	}
	if calls, id := reader.called(); calls != 1 || id != wf.ID {
		t.Errorf("reader got %d calls, last id %q; want 1 call with %q", calls, id, wf.ID)
	}
	if n := countLevel(t, logs, "WARN") + countLevel(t, logs, "ERROR"); n != 0 {
		t.Errorf("warning and error entries = %d, want 0", n)
	}
}

func TestGetWorkflow_MemberSet(t *testing.T) {
	reader := &fakeWorkflowReader{wf: fullyPopulatedWorkflow()}
	rec := getStatus(t, newStatusChain(reader, slog.New(slog.DiscardHandler)), http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", rec.Code, rec.Body.String())
	}
	assertStatusMemberSet(t, rec.Body.Bytes(), []bool{false, false, false})
}

func TestGetWorkflow_QueryStringAndBodyIgnored(t *testing.T) {
	reader := &fakeWorkflowReader{wf: sampleWorkflow()}
	chain := newStatusChain(reader, slog.New(slog.DiscardHandler))
	plain := getStatus(t, chain, http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody)
	for name, rec := range map[string]*httptest.ResponseRecorder{
		"query string": getStatus(t, chain, http.MethodGet, "/api/v1/workflows/"+statusID+"?x=1", http.NoBody),
		"body":         getStatus(t, chain, http.MethodGet, "/api/v1/workflows/"+statusID, strings.NewReader(`{"tasks":[]}`)),
	} {
		if rec.Code != plain.Code || !bytes.Equal(rec.Body.Bytes(), plain.Body.Bytes()) {
			t.Errorf("%s: %d %s, want %d %s", name, rec.Code, rec.Body.String(), plain.Code, plain.Body.String())
		}
	}
}

func TestGetWorkflow_Head(t *testing.T) {
	srv := httptest.NewServer(newStatusChain(&fakeWorkflowReader{wf: sampleWorkflow()}, slog.New(slog.DiscardHandler)))
	t.Cleanup(srv.Close)
	do := func(method string) (status int, header http.Header, body []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+"/api/v1/workflows/"+statusID, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		defer func() {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("close response body: %v", closeErr)
			}
		}()
		body, err = io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("%s: read body: %v", method, err)
		}
		return resp.StatusCode, resp.Header, body
	}
	getStatusCode, getHeader, _ := do(http.MethodGet)
	headStatusCode, headHeader, body := do(http.MethodHead)

	if headStatusCode != getStatusCode || headStatusCode != http.StatusOK {
		t.Errorf("HEAD status = %d, GET status = %d, want both 200", headStatusCode, getStatusCode)
	}
	if hct, gct := headHeader.Get("Content-Type"), getHeader.Get("Content-Type"); hct != gct {
		t.Errorf("HEAD Content-Type = %q, GET %q", hct, gct)
	}
	if len(body) != 0 {
		t.Errorf("HEAD body = %q, want empty", body)
	}
	hid, gid := headHeader.Get(requestIDHeader), getHeader.Get(requestIDHeader)
	if hid == "" || hid == gid {
		t.Errorf("HEAD X-Request-ID = %q, GET %q; want its own non-empty value", hid, gid)
	}
}

func TestGetWorkflow_OtherMethods(t *testing.T) {
	reader := &fakeWorkflowReader{wf: sampleWorkflow()}
	chain := newStatusChain(reader, slog.New(slog.DiscardHandler))
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		t.Run(method, func(t *testing.T) {
			rec := getStatus(t, chain, method, "/api/v1/workflows/"+statusID, http.NoBody)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("status = %d, want 405", rec.Code)
			}
			allow := rec.Header().Get("Allow")
			if !strings.Contains(allow, http.MethodGet) || !strings.Contains(allow, http.MethodHead) {
				t.Errorf("Allow = %q, want GET and HEAD", allow)
			}
			if rec.Header().Get(requestIDHeader) == "" {
				t.Error("no X-Request-ID header")
			}
		})
	}
	if calls, _ := reader.called(); calls != 0 {
		t.Errorf("reader called %d times, want 0", calls)
	}
}

func TestGetWorkflow_PathBoundaries(t *testing.T) {
	reader := &fakeWorkflowReader{wf: sampleWorkflow()}
	chain := newStatusChain(reader, slog.New(slog.DiscardHandler))
	tests := []struct {
		path   string
		status int
		allow  string
	}{
		{path: "/api/v1/workflows", status: http.StatusMethodNotAllowed, allow: http.MethodPost},
		{path: "/api/v1/workflows/", status: http.StatusNotFound},
		{path: "/api/v1/workflows/" + statusID + "/tasks", status: http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			rec := getStatus(t, chain, http.MethodGet, tt.path, http.NoBody)
			if rec.Code != tt.status {
				t.Errorf("status = %d, want %d", rec.Code, tt.status)
			}
			if tt.allow != "" && rec.Header().Get("Allow") != tt.allow {
				t.Errorf("Allow = %q, want %q", rec.Header().Get("Allow"), tt.allow)
			}
			if tt.status == http.StatusNotFound && strings.Contains(rec.Body.String(), "error_code") {
				t.Errorf("body %q is the error envelope, want the router's plain text", rec.Body.String())
			}
		})
	}
	if calls, _ := reader.called(); calls != 0 {
		t.Errorf("reader called %d times, want 0", calls)
	}
}

func TestGetWorkflow_MemberSetSucceeded(t *testing.T) {
	wf := fullyPopulatedWorkflow()
	for i := range wf.Tasks {
		wf.Tasks[i].State = task.StateSucceeded
	}
	wf.Tasks[1].ResultPayload = json.RawMessage("null")
	wf.Tasks[2].ResultPayload = nil
	rec := getStatus(t, newStatusChain(&fakeWorkflowReader{wf: wf}, slog.New(slog.DiscardHandler)),
		http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", rec.Code, rec.Body.String())
	}
	assertStatusMemberSet(t, rec.Body.Bytes(), []bool{true, true, false})
}

// --- S-11 US3: malformed and unknown identifiers ---

func TestGetWorkflow_MalformedIdentifier(t *testing.T) {
	tests := []struct{ name, segment, raw string }{
		{name: "abc", segment: "abc", raw: "abc"},
		{name: "no hyphens", segment: strings.ReplaceAll(statusID, "-", ""), raw: strings.ReplaceAll(statusID, "-", "")},
		{name: "braced", segment: "%7B" + statusID + "%7D", raw: "{" + statusID + "}"},
		{name: "urn prefix", segment: "urn:uuid:" + statusID, raw: "urn:uuid:" + statusID},
		{name: "trailing character", segment: statusID + "0", raw: statusID + "0"},
		{name: "encoded slash", segment: "a%2Fb", raw: "a/b"},
		{name: "encoded space", segment: statusID[:23] + "%20" + statusID[24:], raw: statusID[:23] + " " + statusID[24:]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := &fakeWorkflowReader{wf: sampleWorkflow()}
			rec := getStatus(t, newStatusChain(reader, slog.New(slog.DiscardHandler)), http.MethodGet, "/api/v1/workflows/"+tt.segment, http.NoBody)

			env := assertEnvelope(t, rec, http.StatusBadRequest, "bad-request")
			if env.Message != msgWorkflowIDNotCanonical {
				t.Errorf("message = %q, want %q", env.Message, msgWorkflowIDNotCanonical)
			}
			if got, want := strings.TrimSpace(rec.Body.String()),
				`{"error_code":"bad-request","message":"workflow id must be a UUID in the 36-character hyphenated form","details":{}}`; got != want {
				t.Errorf("body = %s, want %s", got, want)
			}
			if strings.Contains(rec.Body.String(), tt.raw) {
				t.Errorf("body %s echoes the input", rec.Body.String())
			}
			if rec.Header().Get(requestIDHeader) == "" {
				t.Error("no X-Request-ID header")
			}
			if calls, _ := reader.called(); calls != 0 {
				t.Errorf("reader called %d times, want 0", calls)
			}
		})
	}
}

func TestGetWorkflow_UpperCaseIdentifier(t *testing.T) {
	reader := &fakeWorkflowReader{wf: sampleWorkflow()}
	rec := getStatus(t, newStatusChain(reader, slog.New(slog.DiscardHandler)), http.MethodGet,
		"/api/v1/workflows/"+strings.ToUpper(statusID), http.NoBody)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", rec.Code, rec.Body.String())
	}
	if _, id := reader.called(); id != statusID {
		t.Errorf("reader got id %q, want the lowercased %q", id, statusID)
	}
}

func TestGetWorkflow_NotFound(t *testing.T) {
	logs, logger := newLogCapture()
	// The same wrapping as workflow.Store's getWorkflow, which quotes the identifier.
	reader := &fakeWorkflowReader{errFn: func(_ context.Context, id string) error {
		return fmt.Errorf("workflow store: get by id: %q: %w", id, workflow.ErrNotFound)
	}}
	rec := getStatus(t, newStatusChain(reader, logger), http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody)

	assertEnvelope(t, rec, http.StatusNotFound, "not-found")
	if got, want := strings.TrimSpace(rec.Body.String()), `{"error_code":"not-found","message":"workflow not found","details":{}}`; got != want {
		t.Errorf("body = %s, want %s", got, want)
	}
	if strings.Contains(rec.Body.String(), statusID) {
		t.Errorf("body %s echoes the identifier", rec.Body.String())
	}
	if rec.Header().Get(requestIDHeader) == "" {
		t.Error("no X-Request-ID header")
	}
	if calls, _ := reader.called(); calls != 1 {
		t.Errorf("reader called %d times, want 1", calls)
	}
	if w, e := countLevel(t, logs, "WARN"), countLevel(t, logs, "ERROR"); w != 0 || e != 0 {
		t.Errorf("warning entries = %d, error entries = %d, want 0 and 0", w, e)
	}
}

// --- S-11 US4: Datastore failure and abandoned reads ---

// errQueryRefused stands in for a Datastore failure during a Workflow read.
var errQueryRefused = errors.New("pq: connection refused secret-detail")

func TestGetWorkflow_DatastoreFailure(t *testing.T) {
	logs, logger := newLogCapture()
	reader := &fakeWorkflowReader{err: errQueryRefused}
	rec := getStatus(t, newStatusChain(reader, logger), http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody)

	assertEnvelope(t, rec, http.StatusInternalServerError, "internal-error")
	if got, want := strings.TrimSpace(rec.Body.String()),
		`{"error_code":"internal-error","message":"the workflow could not be read; retry the request","details":{}}`; got != want {
		t.Errorf("body = %s, want %s", got, want)
	}
	if strings.Contains(rec.Body.String(), "secret-detail") {
		t.Errorf("body %s exposes the cause", rec.Body.String())
	}
	requestID := rec.Header().Get(requestIDHeader)
	if requestID == "" {
		t.Error("no X-Request-ID header")
	}
	if calls, _ := reader.called(); calls != 1 {
		t.Errorf("reader called %d times, want 1", calls)
	}
	errorEntries := recordsAtLevel(t, logs, "ERROR")
	if len(errorEntries) != 1 {
		t.Fatalf("error entries = %v, want exactly 1", errorEntries)
	}
	e := errorEntries[0]
	if e["msg"] != "workflow query failed" || e["request_id"] != requestID {
		t.Errorf("error entry = %v, want msg %q and request_id %q", e, "workflow query failed", requestID)
	}
	if cause, _ := e["error"].(string); !strings.Contains(cause, "secret-detail") {
		t.Errorf("error entry %v does not carry the cause", e)
	}
}

func TestGetWorkflow_AbandonedOnCancel(t *testing.T) {
	logs, logger := newLogCapture()
	reader := &fakeWorkflowReader{entered: make(chan struct{})}
	chain := newStatusChain(reader, logger)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		defer close(done)
		chain.ServeHTTP(rec, req)
	}()
	<-reader.entered
	cancel()
	<-done

	requestID := rec.Header().Get(requestIDHeader)
	var started, completed bool
	for _, r := range logs.records(t) {
		switch {
		case r["msg"] == "request started" && r["request_id"] == requestID:
			started = true
		case r["msg"] == "request completed" && r["request_id"] == requestID:
			completed = true
		}
	}
	warnings := recordsAtLevel(t, logs, "WARN")
	if len(warnings) != 1 {
		t.Fatalf("warning entries = %v, want exactly 1", warnings)
	}
	w := warnings[0]
	if w["msg"] != "workflow query abandoned" || w["request_id"] != requestID || requestID == "" {
		t.Errorf("warning entry = %v, want msg %q and request_id %q", w, "workflow query abandoned", requestID)
	}
	if cause, _ := w["error"].(string); !strings.Contains(cause, "context canceled") {
		t.Errorf("warning entry %v does not carry the cause", w)
	}
	if n := countLevel(t, logs, "ERROR"); n != 0 {
		t.Errorf("error entries = %d, want 0", n)
	}
	if !started || !completed {
		t.Errorf("request started = %v, request completed = %v; want both", started, completed)
	}
}

func TestGetWorkflow_NotFoundOnCancelledRequest(t *testing.T) {
	logs, logger := newLogCapture()
	reader := &fakeWorkflowReader{errFn: func(ctx context.Context, _ string) error {
		return fmt.Errorf("workflow store: get by id: %w: %w", ctx.Err(), workflow.ErrNotFound)
	}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rec := httptest.NewRecorder()
	newStatusChain(reader, logger).ServeHTTP(rec,
		httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody))

	assertEnvelope(t, rec, http.StatusNotFound, "not-found")
	if n := countLevel(t, logs, "WARN"); n != 0 {
		t.Errorf("warning entries = %d, want 0", n)
	}
}

func TestGetWorkflow_WorkflowOnCancelledRequest(t *testing.T) {
	logs, logger := newLogCapture()
	wf := sampleWorkflow()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rec := httptest.NewRecorder()
	newStatusChain(&fakeWorkflowReader{wf: wf}, logger).ServeHTTP(rec,
		httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", rec.Code, rec.Body.String())
	}
	if got := decodeBody[WorkflowStatusResponse](t, rec); got.ID != wf.ID || len(got.Tasks) != len(wf.Tasks) {
		t.Errorf("body = %+v, want the Workflow", got)
	}
	if w, e := countLevel(t, logs, "WARN"), countLevel(t, logs, "ERROR"); w != 0 || e != 0 {
		t.Errorf("warning entries = %d, error entries = %d, want 0 and 0", w, e)
	}
}
