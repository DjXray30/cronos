//go:build integration

// HTTP end-to-end tests of GET /api/v1/workflows/{id} (S-11).
//
// They live in package workflow_test, not api_test, for the reason S-10 recorded in
// submission_integration_test.go: they reuse this package's per-test-schema helper newTestDB,
// testContext, newUUID and jsonEqual as they stand, where a copy in api_test would be a third
// occurrence. They also reuse the S-10 submission helpers (submit, bodyOf, taskReq, decodeError).
// The external test package may import cronos/internal/api without an import cycle.
// TestStatusIntegration_TCI005_TC39 carries the TC-I-005 → TC-39 label.
package workflow_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"go.opentelemetry.io/otel/trace/noop"

	"cronos/internal/api"
	"cronos/internal/workflow"
)

// startStatusServer serves both production Workflow routes on db through a real api.Server, so
// the S-07 middleware applies, on a loopback listener bound before Serve starts.
func startStatusServer(t *testing.T, db *sql.DB) (baseURL string) {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	srv := api.NewServer("127.0.0.1:0", time.Second, logger, noop.NewTracerProvider().Tracer(""))
	srv.Handle(api.SubmitWorkflowRoute, api.NewWorkflowHandler(workflow.NewService(db), logger))
	srv.Handle(api.GetWorkflowRoute, api.NewGetWorkflowHandler(workflow.Store{}, db, logger))

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-errCh; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	// Cleanups run last-in-first-out: this closes DefaultClient's idle keep-alive connections to the
	// server before the cleanup above stops it.
	t.Cleanup(http.DefaultClient.CloseIdleConnections)
	return "http://" + ln.Addr().String()
}

// getPath sends GET baseURL+path and returns the status, headers and body.
func getPath(ctx context.Context, t *testing.T, baseURL, path string) (status int, header http.Header, body []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, http.NoBody)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("close response body: %v", closeErr)
		}
	}()
	body, err = io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp.StatusCode, resp.Header, body
}

// getWorkflow GETs /api/v1/workflows/{id}, expects 200 and decodes the body.
func getWorkflow(ctx context.Context, t *testing.T, baseURL, id string) (wf api.WorkflowStatusResponse, body []byte) {
	t.Helper()
	status, _, body := getPath(ctx, t, baseURL, "/api/v1/workflows/"+id)
	if status != http.StatusOK {
		t.Fatalf("GET %s = %d, want 200; body %s", id, status, body)
	}
	if err := json.Unmarshal(body, &wf); err != nil {
		t.Fatalf("decode WorkflowStatusResponse %s: %v", body, err)
	}
	return wf, body
}

// submitNew submits body under a fresh key, expects 201 and returns the key and the new id.
func submitNew(ctx context.Context, t *testing.T, baseURL, body string) (key, id string, header http.Header) {
	t.Helper()
	key = newUUID()
	status, header, respBody := submit(ctx, t, baseURL, key, body)
	if status != http.StatusCreated {
		t.Fatalf("submit = %d, want 201; body %s", status, respBody)
	}
	return key, decodeWorkflow(t, respBody).ID, header
}

// rawTasks decodes the Tasks of a body as member maps, to check which members are present.
func rawTasks(t *testing.T, body []byte) map[string]map[string]json.RawMessage {
	t.Helper()
	var top struct {
		Tasks []map[string]json.RawMessage `json:"tasks"`
	}
	if err := json.Unmarshal(body, &top); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	byName := map[string]map[string]json.RawMessage{}
	for _, tk := range top.Tasks {
		var name string
		if err := json.Unmarshal(tk["name"], &name); err != nil {
			t.Fatalf("decode task name %s: %v", tk["name"], err)
		}
		byName[name] = tk
	}
	return byName
}

// execSQL runs one statement on the test schema.
func execSQL(ctx context.Context, t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(ctx, query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// setTask sets a Task's state and stored result; result nil stores SQL NULL.
func setTask(ctx context.Context, t *testing.T, db *sql.DB, workflowID, name, state string, result any) {
	t.Helper()
	execSQL(ctx, t, db, `UPDATE tasks SET state = $1, result_payload = $2::text::jsonb WHERE workflow_id = $3 AND name = $4`,
		state, result, workflowID, name)
}

// assertMatchesStore compares every member of got with the Datastore's own read of id.
func assertMatchesStore(ctx context.Context, t *testing.T, db *sql.DB, got api.WorkflowStatusResponse) {
	t.Helper()
	stored, err := workflow.Store{}.GetByID(ctx, db, got.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if got.IdempotencyKey != stored.IdempotencyKey || got.Status != string(stored.Status) ||
		!got.CreatedAt.Equal(stored.CreatedAt) || !got.UpdatedAt.Equal(stored.UpdatedAt) {
		t.Errorf("Workflow = %+v, stored %+v", got, stored)
	}
	if len(got.Tasks) != len(stored.Tasks) {
		t.Fatalf("tasks = %d, stored %d", len(got.Tasks), len(stored.Tasks))
	}
	for i, s := range stored.Tasks {
		g := got.Tasks[i]
		if g.ID != s.ID || g.Name != s.Name || g.State != string(s.State) || g.AttemptCount != s.AttemptCount ||
			!g.CreatedAt.Equal(s.CreatedAt) || !g.UpdatedAt.Equal(s.UpdatedAt) {
			t.Errorf("task %d = %+v, stored %+v", i, g, s)
		}
	}
}

// TestStatusIntegration_TCI005_TC39 is TC-I-005 → TC-39: a submitted Workflow is read back over
// HTTP with its Task states, and the read reflects stored results and unknown identifiers.
func TestStatusIntegration_TCI005_TC39(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	baseURL := startStatusServer(t, db)

	// US1 AS1–AS4: query by id and by Location.
	key, id, header := submitNew(ctx, t, baseURL, bodyOf(t, taskReq("A"), taskReq("B", "A")))
	got, byID := getWorkflow(ctx, t, baseURL, id)
	status, _, byLocation := getPath(ctx, t, baseURL, header.Get("Location"))
	if status != http.StatusOK || !bytes.Equal(byID, byLocation) {
		t.Errorf("GET Location = %d %s, want 200 and the body of GET by id %s", status, byLocation, byID)
	}
	if got.ID != id || got.IdempotencyKey != key || got.Status != "Pending" || len(got.Tasks) != 2 {
		t.Fatalf("Workflow = %+v, want id %s, key %s, Pending, 2 Tasks", got, id, key)
	}
	for i, want := range []struct{ name, state string }{{"A", "Eligible"}, {"B", "Pending"}} {
		if tk := got.Tasks[i]; tk.Name != want.name || tk.State != want.state || tk.AttemptCount != 0 {
			t.Errorf("task %d = %+v, want %s %s with attempt_count 0", i, tk, want.name, want.state)
		}
	}
	assertMatchesStore(ctx, t, db, got)
	if _, again := getWorkflow(ctx, t, baseURL, id); !bytes.Equal(again, byID) {
		t.Errorf("second query = %s, want the identical body %s", again, byID)
	}

	assertResultsOnlyOnSucceeded(ctx, t, db, baseURL)

	// US3 AS1: a well-formed identifier that was never submitted.
	assertNotFound(ctx, t, baseURL, newUUID())
}

// assertResultsOnlyOnSucceeded is the US2 part of TC-I-005 → TC-39 (AS1–AS4, AS6):
// result_payload appears only on Succeeded Tasks with a stored result, and a submission replay
// never carries it.
func assertResultsOnlyOnSucceeded(ctx context.Context, t *testing.T, db *sql.DB, baseURL string) {
	t.Helper()
	names := []string{"A", "B", "C", "D", "E", "F", "G"}
	reqs := make([]api.TaskRequest, 0, len(names))
	for _, n := range names {
		reqs = append(reqs, taskReq(n))
	}
	resultsBody := bodyOf(t, reqs...)
	resultsKey, resultsID, _ := submitNew(ctx, t, baseURL, resultsBody)
	setTask(ctx, t, db, resultsID, "A", "Succeeded", `{"rows": 3}`)
	setTask(ctx, t, db, resultsID, "B", "Succeeded", "null")
	setTask(ctx, t, db, resultsID, "C", "Succeeded", nil)
	for name, state := range map[string]string{"D": "Pending", "E": "Eligible", "F": "Claimed", "G": "Failed"} {
		setTask(ctx, t, db, resultsID, name, state, `{"x":1}`)
	}
	_, body := getWorkflow(ctx, t, baseURL, resultsID)
	tasks := rawTasks(t, body)
	if r, ok := tasks["A"]["result_payload"]; !ok || !jsonEqual(t, r, []byte(`{"rows": 3}`)) {
		t.Errorf("A result_payload present %v = %s, want {\"rows\": 3}", ok, r)
	}
	if r, ok := tasks["B"]["result_payload"]; !ok || string(r) != "null" {
		t.Errorf("B result_payload present %v = %s, want null", ok, r)
	}
	for _, name := range []string{"C", "D", "E", "F", "G"} {
		if r, ok := tasks[name]["result_payload"]; ok {
			t.Errorf("%s result_payload = %s, want no member", name, r)
		}
	}

	assertReplayOmitsResults(ctx, t, baseURL, resultsKey, resultsBody)
}

// assertReplayOmitsResults resubmits body under key (US2 AS6, FR-012): the replay shows the
// Succeeded state of Task A but never a result.
func assertReplayOmitsResults(ctx context.Context, t *testing.T, baseURL, key, body string) {
	t.Helper()
	status, _, replay := submit(ctx, t, baseURL, key, body)
	if status != http.StatusOK {
		t.Fatalf("replay = %d, want 200; body %s", status, replay)
	}
	replayTasks := rawTasks(t, replay)
	if s := string(replayTasks["A"]["state"]); s != `"Succeeded"` {
		t.Errorf("replay A state = %s, want \"Succeeded\"", s)
	}
	for name, tk := range replayTasks {
		if r, ok := tk["result_payload"]; ok {
			t.Errorf("replay %s result_payload = %s, want no member", name, r)
		}
	}
}

// assertNotFound expects GET /api/v1/workflows/{id} to be 404 not-found without echoing id.
func assertNotFound(ctx context.Context, t *testing.T, baseURL, id string) {
	t.Helper()
	status, header, body := getPath(ctx, t, baseURL, "/api/v1/workflows/"+id)
	if status != http.StatusNotFound {
		t.Fatalf("GET %s = %d, want 404; body %s", id, status, body)
	}
	e := decodeError(t, body)
	if e.ErrorCode != "not-found" || e.Details == nil || len(e.Details) != 0 || strings.Contains(e.Message, id) {
		t.Errorf("404 body = %s, want not-found, details {} and no identifier", body)
	}
	if header.Get("X-Request-ID") == "" {
		t.Error("404 has no X-Request-ID")
	}
}

func TestStatusIntegration_StoredOrder(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	baseURL := startStatusServer(t, db)

	_, id, _ := submitNew(ctx, t, baseURL, bodyOf(t, taskReq("b"), taskReq("a"), taskReq("C")))
	got, _ := getWorkflow(ctx, t, baseURL, id)
	names := make([]string, 0, len(got.Tasks))
	for _, tk := range got.Tasks {
		names = append(names, tk.Name)
	}
	if strings.Join(names, ",") != "C,a,b" {
		t.Errorf("task order = %v, want stored order [C a b]", names)
	}
	assertMatchesStore(ctx, t, db, got)
}

func TestStatusIntegration_ReflectsCurrentStoredValues(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	baseURL := startStatusServer(t, db)
	_, id, _ := submitNew(ctx, t, baseURL, bodyOf(t, taskReq("A"), taskReq("B", "A")))

	execSQL(ctx, t, db, `UPDATE workflows SET status = 'Succeeded' WHERE id = $1`, id)
	got, _ := getWorkflow(ctx, t, baseURL, id)
	if got.Status != "Succeeded" || got.Tasks[0].State != "Eligible" || got.Tasks[1].State != "Pending" {
		t.Errorf("after status update: %s, %s, %s; want Succeeded, Eligible, Pending", got.Status, got.Tasks[0].State, got.Tasks[1].State)
	}

	execSQL(ctx, t, db, `UPDATE tasks SET state = 'Failed' WHERE workflow_id = $1 AND name = 'A'`, id)
	got, _ = getWorkflow(ctx, t, baseURL, id)
	if got.Status != "Succeeded" || got.Tasks[0].State != "Failed" || got.Tasks[1].State != "Pending" {
		t.Errorf("after state update: %s, %s, %s; want Succeeded, Failed, Pending", got.Status, got.Tasks[0].State, got.Tasks[1].State)
	}
}

func TestStatusIntegration_TenThousandTasks(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	baseURL := startStatusServer(t, db)

	const n = 10_000
	tasks := make([]api.TaskRequest, 0, n)
	for i := range n {
		tasks = append(tasks, taskReq(fmt.Sprintf("t%05d", i)))
	}
	_, id, _ := submitNew(ctx, t, baseURL, bodyOf(t, tasks...))
	got, _ := getWorkflow(ctx, t, baseURL, id)
	if len(got.Tasks) != n {
		t.Fatalf("tasks = %d, want %d", len(got.Tasks), n)
	}
	seen := make(map[string]int, n)
	for _, tk := range got.Tasks {
		seen[tk.Name]++
	}
	for i := range n {
		if name := fmt.Sprintf("t%05d", i); seen[name] != 1 {
			t.Errorf("task %s present %d times, want once", name, seen[name])
		}
	}
}

func TestStatusIntegration_AllSucceededWithResults(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	baseURL := startStatusServer(t, db)
	_, id, _ := submitNew(ctx, t, baseURL, bodyOf(t, taskReq("A"), taskReq("B"), taskReq("C")))

	big, err := json.Marshal(strings.Repeat("r", 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	results := map[string]string{"A": `{"rows": 3, "ok": true}`, "B": `[1, [2, [3]], {"k": "v"}]`, "C": string(big)}
	for name, result := range results {
		setTask(ctx, t, db, id, name, "Succeeded", result)
	}
	_, body := getWorkflow(ctx, t, baseURL, id)
	tasks := rawTasks(t, body)
	for name, result := range results {
		r, ok := tasks[name]["result_payload"]
		if !ok || !jsonEqual(t, r, []byte(result)) {
			t.Errorf("%s result_payload present %v (%d bytes), want %d bytes JSON-equal to the stored value", name, ok, len(r), len(result))
		}
	}
}

func TestStatusIntegration_IdempotencyKeyIsNotAnAddress(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	baseURL := startStatusServer(t, db)
	key, _, _ := submitNew(ctx, t, baseURL, bodyOf(t, taskReq("A")))
	assertNotFound(ctx, t, baseURL, key)
}

func TestStatusIntegration_UpperCaseIdentifier(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	baseURL := startStatusServer(t, db)
	_, id, _ := submitNew(ctx, t, baseURL, bodyOf(t, taskReq("A")))
	got, _ := getWorkflow(ctx, t, baseURL, strings.ToUpper(id))
	if got.ID != id {
		t.Errorf("id = %q, want the stored lowercase %q", got.ID, id)
	}
}

// TestStatusIntegration_DatastoreFailure serves the routes on a closed handle to the test schema,
// so the read fails before any lookup. newTestDB's own handle stays open for the schema teardown.
func TestStatusIntegration_DatastoreFailure(t *testing.T) {
	_, cfg := newTestDB(t)
	ctx := testContext(t)
	closed := stdlib.OpenDB(*cfg)
	if err := closed.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	baseURL := startStatusServer(t, closed)

	status, header, body := getPath(ctx, t, baseURL, "/api/v1/workflows/"+newUUID())
	if status != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body %s", status, body)
	}
	if e := decodeError(t, body); e.ErrorCode != "internal-error" {
		t.Errorf("error_code = %q, want internal-error", e.ErrorCode)
	}
	if header.Get("X-Request-ID") == "" {
		t.Error("500 has no X-Request-ID")
	}
}
