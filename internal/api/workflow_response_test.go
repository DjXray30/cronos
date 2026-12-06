package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
