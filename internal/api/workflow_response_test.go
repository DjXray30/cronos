package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"cronos/internal/task"
	"cronos/internal/workflow"
)

func sampleWorkflow() workflow.Workflow {
	zone := time.FixedZone("UTC+5", 5*60*60)
	at := time.Date(2026, 12, 6, 15, 0, 0, 123456000, zone)
	later := at.Add(time.Second)
	worker, token := "worker-1", "6f1c1f0e-8a43-4c11-9d1e-3b7c2a0f5e01"
	return workflow.Workflow{
		ID: "6f1c2e0a-8c1b-4f7e-9a8e-2d5b9c0e4f11", IdempotencyKey: validKey, Status: workflow.StatusPending,
		CreatedAt: at, UpdatedAt: later,
		Tasks: []task.Task{
			{
				ID: "0b7e0000-0000-4000-8000-000000000001", WorkflowID: "wf", Name: "A", State: task.StateEligible,
				Payload: json.RawMessage(`{"secret":1}`), ResultPayload: json.RawMessage(`{"out":2}`),
				WorkerID: &worker, LeaseToken: &token, ExpiresAt: &at, NextEligibleAt: &later,
				AttemptCount: 3, CreatedAt: at, UpdatedAt: later,
			},
			{ID: "9a420000-0000-4000-8000-000000000002", WorkflowID: "wf", Name: "B", State: task.StatePending, CreatedAt: at, UpdatedAt: at},
		},
	}
}

func TestNewWorkflowResponse_MapsFields(t *testing.T) {
	wf := sampleWorkflow()
	got := newWorkflowResponse(wf)

	if got.ID != wf.ID || got.IdempotencyKey != wf.IdempotencyKey || got.Status != "Pending" {
		t.Errorf("workflow fields = %+v", got)
	}
	if !got.CreatedAt.Equal(wf.CreatedAt) || got.CreatedAt.Location() != time.UTC || !got.UpdatedAt.Equal(wf.UpdatedAt) {
		t.Errorf("workflow timestamps = %v, %v, want %v, %v in UTC", got.CreatedAt, got.UpdatedAt, wf.CreatedAt, wf.UpdatedAt)
	}
	if len(got.Tasks) != 2 || got.Tasks[0].Name != "A" || got.Tasks[1].Name != "B" {
		t.Fatalf("tasks = %+v, want A then B", got.Tasks)
	}
	a := got.Tasks[0]
	if a.ID != wf.Tasks[0].ID || a.State != "Eligible" || a.AttemptCount != 3 ||
		!a.CreatedAt.Equal(wf.Tasks[0].CreatedAt) || !a.UpdatedAt.Equal(wf.Tasks[0].UpdatedAt) || a.UpdatedAt.Location() != time.UTC {
		t.Errorf("task A = %+v", a)
	}
}

func TestNewWorkflowResponse_EncodesUTCAndOmitsInternalFields(t *testing.T) {
	body, err := json.Marshal(newWorkflowResponse(sampleWorkflow()))
	if err != nil {
		t.Fatal(err)
	}
	s := string(body)
	if !strings.Contains(s, `"created_at":"2026-12-06T10:00:00.123456Z"`) {
		t.Errorf("body %s does not encode created_at in UTC RFC 3339", s)
	}
	for _, key := range []string{"payload", "result_payload", "worker_id", "lease_token", "expires_at", "next_eligible_at"} {
		if strings.Contains(s, `"`+key+`"`) {
			t.Errorf("body %s contains internal key %q", s, key)
		}
	}
	if strings.Contains(s, "secret") || strings.Contains(s, "worker-1") {
		t.Errorf("body %s leaks payload or Lease values", s)
	}
}

func TestNewWorkflowResponse_NoTasksEncodesEmptyArray(t *testing.T) {
	wf := sampleWorkflow()
	wf.Tasks = nil
	body, err := json.Marshal(newWorkflowResponse(wf))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"tasks":[]`) {
		t.Errorf("body %s, want \"tasks\":[]", body)
	}
}

func TestWriteError_Envelope(t *testing.T) {
	rec := httptest.NewRecorder()
	writeError(context.Background(), rec, http.StatusBadRequest, codeCycleDetected, "boom", slog.New(slog.DiscardHandler))

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"error_code":"cycle-detected","message":"boom","details":{}}` {
		t.Errorf("body = %s", got)
	}
}

// --- US-3: identifier capping ---

func TestCapQuotedIdentifiers(t *testing.T) {
	long := strings.Repeat("x", 1<<20)
	cut64 := strings.Repeat("x", 64)
	tests := []struct {
		name, in, want string
	}{
		{name: "1 MiB identifier", in: "task " + strconv.Quote(long) + " is on a dependency cycle", want: `task "` + cut64 + `…" is on a dependency cycle`},
		{name: "64 code points kept", in: strconv.Quote(cut64), want: strconv.Quote(cut64)},
		{name: "65 code points cut", in: strconv.Quote(cut64 + "y"), want: `"` + cut64 + `…"`},
		{name: "multibyte cut on code points", in: strconv.Quote(strings.Repeat("語", 70)), want: `"` + strings.Repeat("語", 64) + `…"`},
		{name: "apostrophe passes through", in: `task "x": payload contains a number outside the Datastore's numeric range`, want: `task "x": payload contains a number outside the Datastore's numeric range`},
		{name: "stray quote passes through", in: `a "b`, want: `a "b`},
		{name: "backquote and apostrophe not openers", in: "it's `" + long[:100] + "`", want: "it's `" + long[:100] + "`"},
		{name: "two identifiers", in: `task "` + long + `" depends on unknown task "` + long + `"`, want: `task "` + cut64 + `…" depends on unknown task "` + cut64 + `…"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := capQuotedIdentifiers(tt.in); got != tt.want {
				t.Errorf("capQuotedIdentifiers() = %.200q, want %.200q", got, tt.want)
			}
		})
	}
}

func TestCapQuotedIdentifiers_InvalidUTF8InsideLiteral(t *testing.T) {
	in := strconv.Quote(strings.Repeat("\xff", 70))
	got := capQuotedIdentifiers(in)
	s, err := strconv.Unquote(got)
	if err != nil {
		t.Fatalf("result %q is not a quoted literal: %v", got, err)
	}
	if n := utf8.RuneCountInString(s); n != 65 {
		t.Errorf("code points = %d, want 64 + the mark", n)
	}
}

// --- S-11: Workflow-status response mapping ---

func TestNewWorkflowStatusResponse_MapsFieldsInOrder(t *testing.T) {
	wf := sampleWorkflow()
	got := newWorkflowStatusResponse(wf)

	if got.ID != wf.ID || got.IdempotencyKey != wf.IdempotencyKey || got.Status != string(wf.Status) ||
		!got.CreatedAt.Equal(wf.CreatedAt) || !got.UpdatedAt.Equal(wf.UpdatedAt) {
		t.Errorf("workflow fields = %+v, want those of %+v", got, wf)
	}
	if len(got.Tasks) != len(wf.Tasks) {
		t.Fatalf("tasks = %d, want %d", len(got.Tasks), len(wf.Tasks))
	}
	for i, src := range wf.Tasks {
		tk := got.Tasks[i]
		if tk.ID != src.ID || tk.Name != src.Name || tk.State != string(src.State) || tk.AttemptCount != src.AttemptCount ||
			!tk.CreatedAt.Equal(src.CreatedAt) || !tk.UpdatedAt.Equal(src.UpdatedAt) {
			t.Errorf("task %d = %+v, want the fields of %+v", i, tk, src)
		}
	}
}

func TestNewWorkflowStatusResponse_EncodesUTC(t *testing.T) {
	body, err := json.Marshal(newWorkflowStatusResponse(sampleWorkflow())) // timestamps in UTC+5
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		CreatedAt string `json:"created_at"`
		UpdatedAt string `json:"updated_at"`
		Tasks     []struct {
			CreatedAt string `json:"created_at"`
			UpdatedAt string `json:"updated_at"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	stamps := make([]string, 0, 2+2*len(decoded.Tasks))
	stamps = append(stamps, decoded.CreatedAt, decoded.UpdatedAt)
	for _, tk := range decoded.Tasks {
		stamps = append(stamps, tk.CreatedAt, tk.UpdatedAt)
	}
	for _, s := range stamps {
		if _, err := time.Parse(time.RFC3339Nano, s); err != nil || !strings.HasSuffix(s, "Z") {
			t.Errorf("timestamp %q, want RFC 3339 in UTC (ending in Z)", s)
		}
	}
}

func TestNewWorkflowStatusResponse_NoTasksEncodesEmptyArray(t *testing.T) {
	wf := sampleWorkflow()
	wf.Tasks = nil
	body, err := json.Marshal(newWorkflowStatusResponse(wf))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"tasks":[]`) {
		t.Errorf("body %s, want \"tasks\":[]", body)
	}
}

func TestNewWorkflowStatusResponse_NamesVerbatim(t *testing.T) {
	names := []string{"tab\tnew\nline\x01", "naïve 日本語 🚀", strings.Repeat("語", 255)}
	wf := sampleWorkflow()
	wf.Tasks = nil
	for i, n := range names {
		wf.Tasks = append(wf.Tasks, task.Task{ID: strconv.Itoa(i), Name: n, State: task.StatePending})
	}
	body, err := json.Marshal(newWorkflowStatusResponse(wf))
	if err != nil {
		t.Fatal(err)
	}
	var got WorkflowStatusResponse
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	for i, n := range names {
		if got.Tasks[i].Name != n {
			t.Errorf("task %d name = %q, want %q", i, got.Tasks[i].Name, n)
		}
	}
	if n := utf8.RuneCountInString(got.Tasks[2].Name); n != 255 {
		t.Errorf("255-code-point name came back with %d code points", n)
	}
}

func TestNewWorkflowStatusResponse_StatusAndStatesAsStored(t *testing.T) {
	for _, status := range []workflow.Status{workflow.StatusSucceeded, "Weird"} {
		t.Run(string(status), func(t *testing.T) {
			wf := sampleWorkflow()
			wf.Status = status
			wf.Tasks[0].State = task.StateFailed
			wf.Tasks[1].State = task.StatePending
			got := newWorkflowStatusResponse(wf)
			if got.Status != string(status) || got.Tasks[0].State != "Failed" || got.Tasks[1].State != "Pending" {
				t.Errorf("status %q, states %q %q; want %q, Failed, Pending", got.Status, got.Tasks[0].State, got.Tasks[1].State, status)
			}
		})
	}
}

// --- S-11 US2: result_payload only on Succeeded Tasks ---

// encodedStatusTask encodes newWorkflowStatusResponse for a single Task with state and result,
// and returns that Task's members.
func encodedStatusTask(t *testing.T, state task.State, result json.RawMessage) map[string]json.RawMessage {
	t.Helper()
	wf := sampleWorkflow()
	wf.Tasks = wf.Tasks[:1]
	wf.Tasks[0].State = state
	wf.Tasks[0].ResultPayload = result
	body, err := json.Marshal(newWorkflowStatusResponse(wf))
	if err != nil {
		t.Fatal(err)
	}
	var top struct {
		Tasks []map[string]json.RawMessage `json:"tasks"`
	}
	if err := json.Unmarshal(body, &top); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	return top.Tasks[0]
}

func TestNewWorkflowStatusResponse_ResultRule(t *testing.T) {
	states := []task.State{task.StatePending, task.StateEligible, task.StateClaimed, task.StateSucceeded, task.StateFailed, "Unknown"}
	results := map[string]json.RawMessage{"value": json.RawMessage(`{"rows":3}`), "json null": json.RawMessage("null"), "sql NULL": nil}
	for _, state := range states {
		for kind, result := range results {
			t.Run(string(state)+"/"+kind, func(t *testing.T) {
				got, present := encodedStatusTask(t, state, result)["result_payload"]
				switch {
				case state != task.StateSucceeded || result == nil:
					if present {
						t.Errorf("result_payload = %s, want no member", got)
					}
				case kind == "json null":
					if !present || string(got) != "null" {
						t.Errorf("result_payload present %v = %s, want null", present, got)
					}
				default:
					if !present {
						t.Fatalf("result_payload absent, want %s", result)
					}
					var a, b any
					if err := json.Unmarshal(got, &a); err != nil {
						t.Fatalf("decode result_payload %s: %v", got, err)
					}
					if err := json.Unmarshal(result, &b); err != nil {
						t.Fatalf("decode stored result %s: %v", result, err)
					}
					if !reflect.DeepEqual(a, b) {
						t.Errorf("result_payload = %s, want %s", got, result)
					}
				}
			})
		}
	}
}

func TestNewWorkflowStatusResponse_ResultJSONTypes(t *testing.T) {
	tests := []struct {
		raw  string
		want any
	}{
		{raw: `"text"`, want: "text"},
		{raw: `42`, want: float64(42)},
		{raw: `[1,[2]]`, want: []any{float64(1), []any{float64(2)}}},
		{raw: `true`, want: true},
		{raw: `false`, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			got := encodedStatusTask(t, task.StateSucceeded, json.RawMessage(tt.raw))["result_payload"]
			var v any
			if err := json.Unmarshal(got, &v); err != nil {
				t.Fatalf("decode %s: %v", got, err)
			}
			if !reflect.DeepEqual(v, tt.want) {
				t.Errorf("result_payload = %#v, want %#v", v, tt.want)
			}
		})
	}
}

func TestNewWorkflowStatusResponse_LargeResultWhole(t *testing.T) {
	big := strings.Repeat("r", 1<<20)
	raw, err := json.Marshal(big)
	if err != nil {
		t.Fatal(err)
	}
	got := encodedStatusTask(t, task.StateSucceeded, raw)["result_payload"]
	var s string
	if err := json.Unmarshal(got, &s); err != nil {
		t.Fatal(err)
	}
	if len(s) != len(big) {
		t.Errorf("result length = %d, want %d", len(s), len(big))
	}
}

// TestNewWorkflowResponse_NeverCarriesResult is the FR-012 guard: the S-10 submission body has no
// result_payload, even for a Succeeded Task with a stored result.
func TestNewWorkflowResponse_NeverCarriesResult(t *testing.T) {
	wf := sampleWorkflow()
	wf.Tasks[0].State = task.StateSucceeded
	body, err := json.Marshal(newWorkflowResponse(wf))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), `"result_payload"`) {
		t.Errorf("submission body %s has result_payload", body)
	}
}
