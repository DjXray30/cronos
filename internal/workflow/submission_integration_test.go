//go:build integration

// HTTP end-to-end tests of POST /api/v1/workflows (S-10).
//
// They live in package workflow_test, not api_test, so they can reuse this package's
// per-test-schema helper newTestDB and its row helpers as they stand: a copy in api_test
// would be the third occurrence of newTestDB (research R-09, plan RK-4). The external test
// package may import cronos/internal/api without an import cycle. Test names carry the
// TC-I labels, so `go test -run TCI` selects them.
package workflow_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"go.opentelemetry.io/otel/trace/noop"

	"cronos/internal/api"
	"cronos/internal/workflow"
)

// canonicalUUID matches lowercase hyphenated UUID text.
var canonicalUUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// rfc3339UTC matches the timestamps of a response body: RFC 3339 in UTC.
var rfc3339UTC = regexp.MustCompile(`"(created_at|updated_at)":"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?)(Z|[+-]\d{2}:\d{2})"`)

// startServer serves h on SubmitWorkflowRoute through a real api.Server, so the S-07
// middleware applies, on a loopback listener bound before Serve starts.
func startServer(t *testing.T, h http.Handler) (baseURL string) {
	t.Helper()
	srv := api.NewServer("127.0.0.1:0", time.Second, slog.New(slog.DiscardHandler), noop.NewTracerProvider().Tracer(""))
	srv.Handle(api.SubmitWorkflowRoute, h)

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
	t.Cleanup(http.DefaultClient.CloseIdleConnections) // runs before the server stops
	return "http://" + ln.Addr().String()
}

// startSubmissionServer serves the production handler and service on db.
func startSubmissionServer(t *testing.T, db *sql.DB) string {
	t.Helper()
	return startServer(t, api.NewWorkflowHandler(workflow.NewService(db), slog.New(slog.DiscardHandler)))
}

// trySubmit POSTs body with key (none if empty) and returns the status, headers and body.
func trySubmit(ctx context.Context, baseURL, key, body string) (status int, header http.Header, respBody []byte, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/v1/workflows", strings.NewReader(body))
	if err != nil {
		return 0, nil, nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	respBody, err = io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("read body: %w", err)
	}
	return resp.StatusCode, resp.Header, respBody, nil
}

func submit(ctx context.Context, t *testing.T, baseURL, key, body string) (status int, header http.Header, respBody []byte) {
	t.Helper()
	status, header, respBody, err := trySubmit(ctx, baseURL, key, body)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return status, header, respBody
}

func decodeWorkflow(t *testing.T, body []byte) api.WorkflowResponse {
	t.Helper()
	var wf api.WorkflowResponse
	if err := json.Unmarshal(body, &wf); err != nil {
		t.Fatalf("decode WorkflowResponse %s: %v", body, err)
	}
	return wf
}

func decodeError(t *testing.T, body []byte) api.ErrorResponse {
	t.Helper()
	var e api.ErrorResponse
	if err := json.Unmarshal(body, &e); err != nil {
		t.Fatalf("decode ErrorResponse %s: %v", body, err)
	}
	return e
}

// bodyOf encodes a submission body.
func bodyOf(t *testing.T, tasks ...api.TaskRequest) string {
	t.Helper()
	if tasks == nil {
		tasks = []api.TaskRequest{}
	}
	b, err := json.Marshal(api.SubmitWorkflowRequest{Tasks: tasks})
	if err != nil {
		t.Fatalf("encode body: %v", err)
	}
	return string(b)
}

func taskReq(id string, prereqs ...string) api.TaskRequest {
	return api.TaskRequest{ID: id, Prerequisites: prereqs}
}

// abBody is A with a payload and B depending on A.
func abBody(t *testing.T) string {
	t.Helper()
	return bodyOf(t, api.TaskRequest{ID: "A", Payload: json.RawMessage(`{"url":"https://example.test"}`)}, taskReq("B", "A"))
}

// --- notification helpers (second copy of internal/task/store_integration_test.go) ---

// listen opens a dedicated connection listening on task_eligible.
func listen(ctx context.Context, t *testing.T, cfg *pgx.ConnConfig) *pgx.Conn {
	t.Helper()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect listener: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	if _, err := conn.Exec(ctx, "LISTEN task_eligible"); err != nil {
		t.Fatalf("LISTEN: %v", err)
	}
	return conn
}

// sendSentinel commits a task_eligible notification carrying this test's sentinel.
func sendSentinel(ctx context.Context, t *testing.T, db *sql.DB, sentinel string) {
	t.Helper()
	if _, err := db.ExecContext(ctx, `SELECT pg_notify('task_eligible', $1)`, sentinel); err != nil {
		t.Fatalf("send sentinel: %v", err)
	}
}

// collectUntilSentinel reads notifications until sentinel arrives and returns, in arrival
// order, the payloads that are in ownIDs. onOwn, if set, runs as each one arrives.
// Notifications from other tests are ignored.
func collectUntilSentinel(ctx context.Context, t *testing.T, conn *pgx.Conn, sentinel string, ownIDs map[string]bool, onOwn func(id string)) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var own []string
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			t.Fatalf("wait for notification (sentinel not received): %v", err)
		}
		if n.Channel != "task_eligible" {
			continue
		}
		if n.Payload == sentinel {
			return own
		}
		if ownIDs[n.Payload] {
			own = append(own, n.Payload)
			if onOwn != nil {
				onOwn(n.Payload)
			}
		}
	}
}

// schemaTaskIDs returns the id of every Task in this test's schema.
func schemaTaskIDs(ctx context.Context, t *testing.T, db *sql.DB) map[string]bool {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT id::text FROM tasks`)
	if err != nil {
		t.Fatalf("read task ids: %v", err)
	}
	defer rows.Close()
	ids := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan id: %v", err)
		}
		ids[id] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return ids
}

// assertNoNotification checks, with a sentinel, that no Task of this test's schema has been
// notified since the last sentinel.
func assertNoNotification(ctx context.Context, t *testing.T, db *sql.DB, listener *pgx.Conn) {
	t.Helper()
	sentinel := newUUID()
	sendSentinel(ctx, t, db, sentinel)
	if got := collectUntilSentinel(ctx, t, listener, sentinel, schemaTaskIDs(ctx, t, db), nil); len(got) != 0 {
		t.Errorf("notifications = %v, want none", got)
	}
}

// eligibleIDs returns the ids of the response's Eligible Tasks.
func eligibleIDs(wf api.WorkflowResponse) []string {
	var ids []string
	for _, tr := range wf.Tasks {
		if tr.State == "Eligible" {
			ids = append(ids, tr.ID)
		}
	}
	return ids
}

func taskIDSet(wf api.WorkflowResponse) map[string]bool {
	ids := make(map[string]bool, len(wf.Tasks))
	for _, tr := range wf.Tasks {
		ids[tr.ID] = true
	}
	return ids
}

// assertNotifiedExactly checks, with a sentinel, that the Tasks of wf were notified exactly
// once each for its Eligible Tasks and never for the others.
func assertNotifiedExactly(ctx context.Context, t *testing.T, db *sql.DB, listener *pgx.Conn, wf api.WorkflowResponse) {
	t.Helper()
	sentinel := newUUID()
	sendSentinel(ctx, t, db, sentinel)
	got := collectUntilSentinel(ctx, t, listener, sentinel, taskIDSet(wf), nil)
	want := eligibleIDs(wf)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("notified %d ids, want exactly the %d Eligible ids once each", len(got), len(want))
	}
}

// --- response checks ---

// assertResponseMatchesStored checks that the response body equals a fresh read of the
// stored Workflow from the pool.
func assertResponseMatchesStored(ctx context.Context, t *testing.T, db *sql.DB, got api.WorkflowResponse) {
	t.Helper()
	stored, err := workflow.Store{}.GetByIdempotencyKey(ctx, db, got.IdempotencyKey)
	if err != nil {
		t.Fatalf("read stored Workflow: %v", err)
	}
	if got.ID != stored.ID || got.Status != string(stored.Status) ||
		!got.CreatedAt.Equal(stored.CreatedAt) || !got.UpdatedAt.Equal(stored.UpdatedAt) || len(got.Tasks) != len(stored.Tasks) {
		t.Fatalf("response %+v does not match stored %+v", got, stored)
	}
	for i, tr := range got.Tasks {
		s := stored.Tasks[i]
		if tr.ID != s.ID || tr.Name != s.Name || tr.State != string(s.State) || tr.AttemptCount != s.AttemptCount ||
			!tr.CreatedAt.Equal(s.CreatedAt) || !tr.UpdatedAt.Equal(s.UpdatedAt) {
			t.Errorf("task %d: response %+v, stored %+v", i, tr, s)
		}
	}
}

// assertRejected checks the status and error code of a rejection and that nothing was
// stored for key.
func assertRejected(ctx context.Context, t *testing.T, db *sql.DB, status int, header http.Header, body []byte, wantStatus int, wantCode, key string) api.ErrorResponse {
	t.Helper()
	if status != wantStatus {
		t.Errorf("status = %d, want %d; body %s", status, wantStatus, body)
	}
	if ct := header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	e := decodeError(t, body)
	if e.ErrorCode != wantCode || e.Details == nil || len(e.Details) != 0 {
		t.Errorf("envelope = %+v, want error_code %q and empty details", e, wantCode)
	}
	if key != "" {
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{})
	}
	return e
}

// --- US-1 ---

// TC-I-001 → TC-05: US-1 AS1–AS3.
func TestSubmitIntegration_TCI001_TC05(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)
	listener := listen(ctx, t, cfg)
	key := newUUID()

	status, header, body := submit(ctx, t, baseURL, key, abBody(t))

	if status != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body %s", status, body)
	}
	wf := decodeWorkflow(t, body)
	assertTCI001Response(t, header, body, wf, key)
	assertTCI001Stored(ctx, t, db, wf, key)

	// Exactly one notification, for A, and the Workflow is readable when it arrives.
	sentinel := newUUID()
	sendSentinel(ctx, t, db, sentinel)
	got := collectUntilSentinel(ctx, t, listener, sentinel, taskIDSet(wf), func(string) {
		if _, err := (workflow.Store{}).GetByID(ctx, db, wf.ID); err != nil {
			t.Errorf("Workflow not readable when its notification arrived: %v", err)
		}
	})
	if want := eligibleIDs(wf); len(got) != 1 || len(want) != 1 || got[0] != want[0] {
		t.Errorf("notifications = %v, want exactly A's id %v", got, want)
	}

	assertResponseMatchesStored(ctx, t, db, wf)
}

// assertTCI001Response checks the headers and body of the TC-I-001 201 response.
func assertTCI001Response(t *testing.T, header http.Header, body []byte, wf api.WorkflowResponse, key string) {
	t.Helper()
	if ct := header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	if loc := header.Get("Location"); loc != "/api/v1/workflows/"+wf.ID {
		t.Errorf("Location = %q, want /api/v1/workflows/%s", loc, wf.ID)
	}
	if header.Get("X-Request-ID") == "" {
		t.Error("no X-Request-ID")
	}
	if wf.Status != "Pending" || wf.IdempotencyKey != key || len(wf.Tasks) != 2 || !canonicalUUID.MatchString(wf.ID) {
		t.Fatalf("Workflow = %+v", wf)
	}
	states := map[string]string{}
	for _, tr := range wf.Tasks {
		states[tr.Name] = tr.State
		if tr.AttemptCount != 0 || !canonicalUUID.MatchString(tr.ID) {
			t.Errorf("task %+v: want attempt_count 0 and a canonical id", tr)
		}
	}
	if states["A"] != "Eligible" || states["B"] != "Pending" {
		t.Errorf("states = %v, want A Eligible, B Pending", states)
	}
	stamps := rfc3339UTC.FindAllSubmatch(body, -1)
	if len(stamps) != 6 {
		t.Errorf("timestamps found = %d, want 6 in %s", len(stamps), body)
	}
	for _, m := range stamps {
		if string(m[4]) != "Z" {
			t.Errorf("timestamp %s is not UTC", m[0])
		}
	}
}

// assertTCI001Stored checks the TC-I-001 rows from the pool: one Workflow, Tasks A and B with
// no Lease or result fields and the submitted payloads, and the single edge A -> B.
func assertTCI001Stored(ctx context.Context, t *testing.T, db *sql.DB, wf api.WorkflowResponse, key string) {
	t.Helper()
	assertCounts(t, countByKey(ctx, t, db, key), rowCounts{workflows: 1, tasks: 2, edges: 1})
	rows, err := db.QueryContext(ctx, `
		SELECT t.name, t.attempt_count,
		       t.worker_id IS NULL AND t.lease_token IS NULL AND t.expires_at IS NULL
		           AND t.next_eligible_at IS NULL AND t.result_payload IS NULL,
		       t.payload::text
		FROM tasks t JOIN workflows w ON w.id = t.workflow_id
		WHERE w.idempotency_key = $1 ORDER BY t.name`, key)
	if err != nil {
		t.Fatalf("read tasks: %v", err)
	}
	defer rows.Close()
	wantPayload := map[string]string{"A": `{"url":"https://example.test"}`, "B": `{}`}
	for rows.Next() {
		var name, payload string
		var attempts int
		var nulls bool
		if err := rows.Scan(&name, &attempts, &nulls, &payload); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if attempts != 0 || !nulls || !jsonEqual(t, []byte(payload), []byte(wantPayload[name])) {
			t.Errorf("task %s = (%d, nulls %v, %s)", name, attempts, nulls, payload)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	var prereq, dependent string
	if err := db.QueryRowContext(ctx, `
		SELECT p.name, d.name FROM task_edges e
		JOIN tasks p ON p.id = e.prereq_id JOIN tasks d ON d.id = e.dependent_id
		WHERE d.workflow_id = $1`, wf.ID).Scan(&prereq, &dependent); err != nil {
		t.Fatalf("read edge: %v", err)
	}
	if prereq != "A" || dependent != "B" {
		t.Errorf("edge = %s -> %s, want A -> B", prereq, dependent)
	}
}

func TestSubmitIntegration_ValidSubmissions(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)
	listener := listen(ctx, t, cfg)

	t.Run("three independent tasks are all Eligible", func(t *testing.T) {
		status, _, body := submit(ctx, t, baseURL, newUUID(), bodyOf(t, taskReq("x"), taskReq("y"), taskReq("z")))
		if status != http.StatusCreated {
			t.Fatalf("status = %d; body %s", status, body)
		}
		wf := decodeWorkflow(t, body)
		if n := len(eligibleIDs(wf)); n != 3 {
			t.Errorf("Eligible = %d, want 3", n)
		}
		assertNotifiedExactly(ctx, t, db, listener, wf)
		assertResponseMatchesStored(ctx, t, db, wf)
	})

	t.Run("payloads are stored without coercion", func(t *testing.T) {
		tests := []struct {
			name    string
			payload json.RawMessage
			stored  string
		}{
			{name: "absent", payload: nil, stored: `{}`},
			{name: "null", payload: json.RawMessage(`null`), stored: `null`},
			{name: "number", payload: json.RawMessage(`42`), stored: `42`},
			{name: "string", payload: json.RawMessage(`"s"`), stored: `"s"`},
			{name: "bool", payload: json.RawMessage(`true`), stored: `true`},
			{name: "array", payload: json.RawMessage(`[1,{"a":2}]`), stored: `[1,{"a":2}]`},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				key := newUUID()
				status, _, body := submit(ctx, t, baseURL, key, bodyOf(t, api.TaskRequest{ID: "p", Payload: tt.payload}))
				if status != http.StatusCreated {
					t.Fatalf("status = %d; body %s", status, body)
				}
				var stored string
				if err := db.QueryRowContext(ctx, `
					SELECT t.payload::text FROM tasks t JOIN workflows w ON w.id = t.workflow_id
					WHERE w.idempotency_key = $1`, key).Scan(&stored); err != nil {
					t.Fatalf("read payload: %v", err)
				}
				if !jsonEqual(t, []byte(stored), []byte(tt.stored)) {
					t.Errorf("stored payload = %s, want %s", stored, tt.stored)
				}
			})
		}
		assertNoNotificationBeyondEligible(ctx, t, db, listener)
	})

	t.Run("10,000 independent tasks", func(t *testing.T) {
		tasks := make([]api.TaskRequest, 10_000)
		for i := range tasks {
			tasks[i] = taskReq(fmt.Sprintf("t%d", i))
		}
		status, _, body := submit(ctx, t, baseURL, newUUID(), bodyOf(t, tasks...))
		if status != http.StatusCreated {
			t.Fatalf("status = %d; body %.300s", status, body)
		}
		wf := decodeWorkflow(t, body)
		if n := len(eligibleIDs(wf)); n != 10_000 {
			t.Errorf("Eligible = %d, want 10000", n)
		}
		assertNotifiedExactly(ctx, t, db, listener, wf)
	})

	t.Run("200 parallel chains of 50", func(t *testing.T) {
		key := newUUID()
		tasks := make([]api.TaskRequest, 0, 10_000)
		for c := range 200 {
			for p := range 50 {
				if p == 0 {
					tasks = append(tasks, taskReq(fmt.Sprintf("c%d-%d", c, p)))
				} else {
					tasks = append(tasks, taskReq(fmt.Sprintf("c%d-%d", c, p), fmt.Sprintf("c%d-%d", c, p-1)))
				}
			}
		}
		status, _, body := submit(ctx, t, baseURL, key, bodyOf(t, tasks...))
		if status != http.StatusCreated {
			t.Fatalf("status = %d; body %.300s", status, body)
		}
		wf := decodeWorkflow(t, body)
		if n := len(eligibleIDs(wf)); n != 200 {
			t.Errorf("Eligible = %d, want 200", n)
		}
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{workflows: 1, tasks: 10_000, edges: 9_800})
		assertNotifiedExactly(ctx, t, db, listener, wf)
	})
}

// assertNoNotificationBeyondEligible drains, with a sentinel, the notifications of every Task
// in the schema and checks that each one is an Eligible Task notified once.
func assertNoNotificationBeyondEligible(ctx context.Context, t *testing.T, db *sql.DB, listener *pgx.Conn) {
	t.Helper()
	sentinel := newUUID()
	sendSentinel(ctx, t, db, sentinel)
	got := collectUntilSentinel(ctx, t, listener, sentinel, schemaTaskIDs(ctx, t, db), nil)
	seen := map[string]bool{}
	for _, id := range got {
		var state string
		if err := db.QueryRowContext(ctx, `SELECT state FROM tasks WHERE id = $1`, id).Scan(&state); err != nil {
			t.Fatalf("read state: %v", err)
		}
		if state != "Eligible" || seen[id] {
			t.Errorf("notification for %s (state %s, repeated %v)", id, state, seen[id])
		}
		seen[id] = true
	}
}

func TestSubmitIntegration_DatastoreUnavailable(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	listener := listen(ctx, t, cfg)
	closed := stdlib.OpenDB(*cfg)
	if err := closed.Close(); err != nil {
		t.Fatalf("close pool: %v", err)
	}
	baseURL := startServer(t, api.NewWorkflowHandler(workflow.NewService(closed), slog.New(slog.DiscardHandler)))
	key := newUUID()

	status, header, body := submit(ctx, t, baseURL, key, abBody(t))

	e := assertRejected(ctx, t, db, status, header, body, http.StatusInternalServerError, "internal-error", key)
	if e.Message != "the submission could not be completed; its outcome is unknown, retry with the same Idempotency-Key" {
		t.Errorf("message = %q", e.Message)
	}
	if header.Get("X-Request-ID") == "" {
		t.Error("no X-Request-ID")
	}
	assertNoNotification(ctx, t, db, listener)
}

// --- US-2 ---

// TC-I-002 → TC-17: US-2 AS1–AS2.
func TestSubmitIntegration_TCI002_TC17(t *testing.T) {
	db, _ := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)

	t.Run("sequential resubmission", func(t *testing.T) {
		key := newUUID()
		status, _, body := submit(ctx, t, baseURL, key, abBody(t))
		if status != http.StatusCreated {
			t.Fatalf("first status = %d; body %s", status, body)
		}
		first := decodeWorkflow(t, body)

		status, header, body := submit(ctx, t, baseURL, key, abBody(t))
		if status != http.StatusOK {
			t.Fatalf("second status = %d, want 200; body %s", status, body)
		}
		if loc := header.Get("Location"); loc != "" {
			t.Errorf("Location = %q, want none", loc)
		}
		if again := decodeWorkflow(t, body); again.ID != first.ID {
			t.Errorf("id = %s, want %s", again.ID, first.ID)
		}
	})

	t.Run("concurrent pair", func(t *testing.T) {
		const key = "123e4567-e89b-12d3-a456-426614174000"
		results := runConcurrent(ctx, t, baseURL, key, abBody(t), 2)
		assertOneCreated(t, results)
		assertCounts(t, countByKey(ctx, t, db, key), rowCounts{workflows: 1, tasks: 2, edges: 1})
	})
}

// submitResult is the outcome of one concurrent submission.
type submitResult struct {
	status int
	id     string
	err    error
}

// runConcurrent starts n identical submissions together and waits for all of them.
func runConcurrent(ctx context.Context, t *testing.T, baseURL, key, body string, n int) []submitResult {
	t.Helper()
	results := make([]submitResult, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			status, _, respBody, err := trySubmit(ctx, baseURL, key, body)
			results[i] = submitResult{status: status, err: err}
			if err == nil {
				var wf api.WorkflowResponse
				results[i].err = json.Unmarshal(respBody, &wf)
				results[i].id = wf.ID
			}
		})
	}
	close(start)
	wg.Wait()
	return results
}

// assertOneCreated checks that exactly one result is 201, the rest 200, all with one id.
func assertOneCreated(t *testing.T, results []submitResult) {
	t.Helper()
	created := 0
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("submission %d: %v", i, r.err)
		}
		switch r.status {
		case http.StatusCreated:
			created++
		case http.StatusOK:
		default:
			t.Errorf("submission %d: status %d", i, r.status)
		}
		if r.id != results[0].id || r.id == "" {
			t.Errorf("submission %d: id %q, want %q", i, r.id, results[0].id)
		}
	}
	if created != 1 {
		t.Errorf("201 responses = %d, want exactly 1", created)
	}
}

func TestSubmitIntegration_Resubmission(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)
	listener := listen(ctx, t, cfg)

	t.Run("20 concurrent submissions, 10 rounds", func(t *testing.T) {
		body := bodyOf(t, taskReq("r1"), taskReq("r2"), taskReq("d", "r1", "r2"))
		for round := range 10 {
			key := newUUID()
			results := runConcurrent(ctx, t, baseURL, key, body, 20)
			assertOneCreated(t, results)
			assertCounts(t, countByKey(ctx, t, db, key), rowCounts{workflows: 1, tasks: 3, edges: 2})
			_, _, respBody := submit(ctx, t, baseURL, key, body)
			wf := decodeWorkflow(t, respBody)
			if n := len(eligibleIDs(wf)); n != 2 {
				t.Errorf("round %d: Eligible = %d, want 2", round, n)
			}
			assertNotifiedExactly(ctx, t, db, listener, wf)
		}
	})

	t.Run("different tasks under an existing key", func(t *testing.T) {
		key := newUUID()
		status, _, body := submit(ctx, t, baseURL, key, abBody(t))
		if status != http.StatusCreated {
			t.Fatalf("status = %d", status)
		}
		original := decodeWorkflow(t, body)
		assertNotifiedExactly(ctx, t, db, listener, original)
		before := countAll(ctx, t, db)

		status, _, body = submit(ctx, t, baseURL, key, bodyOf(t, taskReq("X"), taskReq("Y"), taskReq("Z")))
		if status != http.StatusOK {
			t.Fatalf("status = %d, want 200", status)
		}
		if got := decodeWorkflow(t, body); got.ID != original.ID || len(got.Tasks) != 2 {
			t.Errorf("Workflow = %+v, want the original", got)
		}
		assertCounts(t, countAll(ctx, t, db), before)
		assertNoNotification(ctx, t, db, listener)
	})

	t.Run("current state is returned", func(t *testing.T) {
		key := newUUID()
		_, _, body := submit(ctx, t, baseURL, key, abBody(t))
		wf := decodeWorkflow(t, body)
		assertNotifiedExactly(ctx, t, db, listener, wf)
		if _, err := db.ExecContext(ctx, `UPDATE tasks SET state = 'Failed' WHERE workflow_id = $1 AND name = 'B'`, wf.ID); err != nil {
			t.Fatalf("update state: %v", err)
		}
		_, _, body = submit(ctx, t, baseURL, key, abBody(t))
		for _, tr := range decodeWorkflow(t, body).Tasks {
			if tr.Name == "B" && tr.State != "Failed" {
				t.Errorf("B state = %s, want the current Failed", tr.State)
			}
		}
	})

	t.Run("uppercase key resolves to the lowercase Workflow", func(t *testing.T) {
		key := newUUID()
		status, _, body := submit(ctx, t, baseURL, key, abBody(t))
		if status != http.StatusCreated {
			t.Fatalf("status = %d", status)
		}
		first := decodeWorkflow(t, body)
		assertNotifiedExactly(ctx, t, db, listener, first)

		status, _, body = submit(ctx, t, baseURL, strings.ToUpper(key), abBody(t))
		got := decodeWorkflow(t, body)
		if status != http.StatusOK || got.ID != first.ID || got.IdempotencyKey != key {
			t.Errorf("status %d, Workflow %s with key %q; want 200, %s, %q", status, got.ID, got.IdempotencyKey, first.ID, key)
		}
	})
}

// --- US-3 ---

// TC-I-003 → TC-04: US-3 AS1.
func TestSubmitIntegration_TCI003_TC04(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)
	listener := listen(ctx, t, cfg)
	key := newUUID()

	status, header, body := submit(ctx, t, baseURL, key, bodyOf(t, taskReq("A", "B"), taskReq("B", "A")))

	assertRejected(ctx, t, db, status, header, body, http.StatusBadRequest, "cycle-detected", key)
	assertCounts(t, countAll(ctx, t, db), rowCounts{})
	assertNoNotification(ctx, t, db, listener)
}

// TC-I-004 → TC-27: US-3 AS2.
func TestSubmitIntegration_TCI004_TC27(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)
	listener := listen(ctx, t, cfg)
	key := newUUID()

	status, header, body := submit(ctx, t, baseURL, key, bodyOf(t, taskReq("A", "C")))

	e := assertRejected(ctx, t, db, status, header, body, http.StatusBadRequest, "invalid-graph", key)
	if !strings.Contains(e.Message, `"C"`) {
		t.Errorf("message = %q, want it to name C", e.Message)
	}
	assertCounts(t, countAll(ctx, t, db), rowCounts{})
	assertNoNotification(ctx, t, db, listener)
}

func TestSubmitIntegration_Rejections(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)
	listener := listen(ctx, t, cfg)

	tooMany := make([]api.TaskRequest, 10_001)
	for i := range tooMany {
		tooMany[i] = taskReq(fmt.Sprintf("t%d", i))
	}
	chain := make([]api.TaskRequest, 51)
	for i := range chain {
		chain[i] = taskReq(fmt.Sprintf("c%d", i))
		if i > 0 {
			chain[i].Prerequisites = []string{fmt.Sprintf("c%d", i-1)}
		}
	}
	tests := []struct {
		name, body, code, contains string
	}{
		{name: "empty tasks", body: bodyOf(t), code: "invalid-graph"},
		{name: "duplicate id", body: bodyOf(t, taskReq("A"), taskReq("A")), code: "invalid-graph"},
		{name: "repeated prerequisite", body: bodyOf(t, taskReq("A"), taskReq("B", "A", "A")), code: "invalid-graph"},
		{name: "10,001 tasks", body: bodyOf(t, tooMany...), code: "invalid-graph", contains: "10000"},
		{name: "51-task chain", body: bodyOf(t, chain...), code: "invalid-graph", contains: "50"},
		{name: "self prerequisite", body: bodyOf(t, taskReq("A", "A")), code: "cycle-detected"},
		{
			name: "payload over 262,144 bytes", code: "bad-request", contains: `task "big"`,
			body: bodyOf(t, api.TaskRequest{ID: "big", Payload: json.RawMessage(`"` + strings.Repeat("x", 262_143) + `"`)}),
		},
		{name: "256-code-point identifier", body: bodyOf(t, taskReq(strings.Repeat("語", 256))), code: "bad-request"},
		{name: "unpaired surrogate in payload", body: `{"tasks":[{"id":"s","payload":{"v":"\ud800"}}]}`, code: "bad-request", contains: `task "s"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := newUUID()
			status, header, body := submit(ctx, t, baseURL, key, tt.body)
			e := assertRejected(ctx, t, db, status, header, body, http.StatusBadRequest, tt.code, key)
			if !strings.Contains(e.Message, tt.contains) {
				t.Errorf("message = %q, want it to contain %q", e.Message, tt.contains)
			}
		})
	}
	assertCounts(t, countAll(ctx, t, db), rowCounts{})
	assertNoNotification(ctx, t, db, listener)
}

func TestSubmitIntegration_Boundaries(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)
	listener := listen(ctx, t, cfg)

	t.Run("payload of exactly 262,144 bytes", func(t *testing.T) {
		body := bodyOf(t, api.TaskRequest{ID: "big", Payload: json.RawMessage(`"` + strings.Repeat("x", 262_142) + `"`)})
		if status, _, respBody := submit(ctx, t, baseURL, newUUID(), body); status != http.StatusCreated {
			t.Errorf("status = %d; body %s", status, respBody)
		}
	})

	t.Run("255-code-point identifier is stored verbatim", func(t *testing.T) {
		id := strings.Repeat("語", 255)
		status, _, body := submit(ctx, t, baseURL, newUUID(), bodyOf(t, taskReq(id)))
		if status != http.StatusCreated {
			t.Fatalf("status = %d; body %s", status, body)
		}
		wf := decodeWorkflow(t, body)
		var stored string
		if err := db.QueryRowContext(ctx, `SELECT name FROM tasks WHERE workflow_id = $1`, wf.ID).Scan(&stored); err != nil {
			t.Fatalf("read name: %v", err)
		}
		if stored != id || wf.Tasks[0].Name != id {
			t.Errorf("stored %q, response %q, want %q", stored, wf.Tasks[0].Name, id)
		}
	})
	assertNoNotificationBeyondEligible(ctx, t, db, listener)
}

func TestSubmitIntegration_ExistingKeySkipsValidationNotWellFormedness(t *testing.T) {
	db, cfg := newTestDB(t)
	ctx := testContext(t)
	baseURL := startSubmissionServer(t, db)
	listener := listen(ctx, t, cfg)
	key := newUUID()
	status, _, body := submit(ctx, t, baseURL, key, abBody(t))
	if status != http.StatusCreated {
		t.Fatalf("status = %d", status)
	}
	original := decodeWorkflow(t, body)
	assertNotifiedExactly(ctx, t, db, listener, original)
	before := countAll(ctx, t, db)

	t.Run("unstorable payload under the existing key gets 200", func(t *testing.T) {
		status, _, body := submit(ctx, t, baseURL, key, `{"tasks":[{"id":"s","payload":{"v":"\ud800"}}]}`)
		if status != http.StatusOK || decodeWorkflow(t, body).ID != original.ID {
			t.Errorf("status = %d, body %s; want 200 with the existing Workflow", status, body)
		}
	})

	t.Run("missing header", func(t *testing.T) {
		status, header, body := submit(ctx, t, baseURL, "", abBody(t))
		assertRejected(ctx, t, db, status, header, body, http.StatusBadRequest, "bad-request", "")
	})

	malformed := []struct {
		name, body string
	}{
		{name: "unknown field name", body: `{"tasks":[{"id":"A","name":"load-test"}]}`},
		{name: "raw invalid UTF-8", body: "{\"tasks\":[{\"id\":\"a\xffb\"}]}"},
		{name: "surrogate in id", body: `{"tasks":[{"id":"\ud800"}]}`},
	}
	keys := []struct {
		which string
		key   func() string
	}{
		{which: "new key", key: newUUID},
		{which: "existing key", key: func() string { return key }},
	}
	for _, tt := range malformed {
		for _, k := range keys {
			t.Run(tt.name+" with "+k.which, func(t *testing.T) {
				status, header, body := submit(ctx, t, baseURL, k.key(), tt.body)
				assertRejected(ctx, t, db, status, header, body, http.StatusBadRequest, "bad-request", "")
			})
		}
	}

	assertCounts(t, countAll(ctx, t, db), before)
	assertNoNotification(ctx, t, db, listener)
}
