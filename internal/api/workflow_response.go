package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"cronos/internal/task"
	"cronos/internal/workflow"
)

// error_code values of the docs/06 error envelope on the Workflow routes. They are part of the API
// contract: Clients branch on them, not on messages, so don't rename them. A 413 also uses
// bad-request.
const (
	codeBadRequest    = "bad-request"
	codeInvalidGraph  = "invalid-graph"
	codeCycleDetected = "cycle-detected"
	codeInternalError = "internal-error"
	// codeNotFound answers a well-formed id that names no Workflow, including a value that is some
	// Workflow's idempotency key. A malformed id gets bad-request instead.
	codeNotFound = "not-found"
)

// maxQuotedIdentifierRunes is how many code points of each quoted identifier or field name an
// error message keeps. Task IDs and member names can be as large as the body allows, and
// messages quote them, including the one rejecting an over-long ID. Counting code points means
// a cut never splits a character.
const maxQuotedIdentifierRunes = 64

// truncationMark (a single code point) is appended inside the quotes of a cut identifier, so
// readers can tell it is incomplete.
const truncationMark = "…"

// WorkflowResponse is the body of both 201 and 200. It is separate from workflow.Workflow, which
// has no json tags and carries Lease fields that must not leak. On 200 it shows the current
// stored state, which may have moved on since submission. Tasks are in stored order (created_at,
// then name), not submission order.
type WorkflowResponse struct {
	ID             string         `json:"id"`
	IdempotencyKey string         `json:"idempotency_key"`
	Status         string         `json:"status"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
	Tasks          []TaskResponse `json:"tasks"`
}

// TaskResponse is one Task of a WorkflowResponse. ID is the Datastore-generated UUID; Name is the
// id the Client submitted. Payloads, result payloads and Lease fields are left out on purpose:
// payloads can be large, and the worker ID and lease token are internal credentials.
type TaskResponse struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	State        string    `json:"state"`
	AttemptCount int       `json:"attempt_count"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// WorkflowStatusResponse is the 200 body of GET /api/v1/workflows/{id}: the Workflow and all its
// Tasks from one read, in stored order, with Status and States as stored. Its members match
// WorkflowResponse so one Client model parses both. The scalar fields are declared rather than
// embedded from WorkflowResponse, whose Tasks field this one would otherwise shadow.
type WorkflowStatusResponse struct {
	ID             string                       `json:"id"`
	IdempotencyKey string                       `json:"idempotency_key"`
	Status         string                       `json:"status"`
	CreatedAt      time.Time                    `json:"created_at"`
	UpdatedAt      time.Time                    `json:"updated_at"`
	Tasks          []WorkflowStatusTaskResponse `json:"tasks"`
}

// WorkflowStatusTaskResponse is one Task of a WorkflowStatusResponse: the embedded TaskResponse
// members, flattened by encoding/json, plus result_payload. It is a separate type so the shared
// members can't drift and the submission response never gains a result.
type WorkflowStatusTaskResponse struct {
	TaskResponse
	// ResultPayload is the stored result of a Succeeded Task, written as raw JSON of any kind
	// (object, array, string, number, boolean or null), not as a quoted string. omitempty drops only
	// nil, so a Task with no stored result has no member, while a stored JSON null appears as null.
	// swaggertype:"object" is read only by swag; OpenAPI 2.0 has no "any JSON value" type.
	ResultPayload json.RawMessage `json:"result_payload,omitempty" swaggertype:"object"`
}

// ErrorResponse is the docs/06 error envelope. Details must be a non-nil empty map: the contract
// requires {}, and a nil map encodes as null.
type ErrorResponse struct {
	ErrorCode string         `json:"error_code"`
	Message   string         `json:"message"`
	Details   map[string]any `json:"details"`
}

// newWorkflowResponse copies wf field by field, never by embedding, so internal fields added
// later can't leak. Timestamps are converted to UTC whatever zone the driver returns, Tasks keep
// stored order, and Tasks is non-nil so an empty list encodes as [].
func newWorkflowResponse(wf workflow.Workflow) WorkflowResponse {
	tasks := make([]TaskResponse, 0, len(wf.Tasks))
	for i := range wf.Tasks {
		t := &wf.Tasks[i]
		tasks = append(tasks, TaskResponse{
			ID:           t.ID,
			Name:         t.Name,
			State:        string(t.State),
			AttemptCount: t.AttemptCount,
			CreatedAt:    t.CreatedAt.UTC(),
			UpdatedAt:    t.UpdatedAt.UTC(),
		})
	}
	return WorkflowResponse{
		ID:             wf.ID,
		IdempotencyKey: wf.IdempotencyKey,
		Status:         string(wf.Status),
		CreatedAt:      wf.CreatedAt.UTC(),
		UpdatedAt:      wf.UpdatedAt.UTC(),
		Tasks:          tasks,
	}
}

// newWorkflowStatusResponse maps wf for GET /api/v1/workflows/{id}. It starts from
// newWorkflowResponse, so shared fields are copied and converted exactly as for submission (UTC
// timestamps, stored order, [] for no Tasks) and internal fields such as Lease data and payloads
// can't leak. It then reads only each Task's State and ResultPayload, attaching the result to
// Succeeded Tasks; base.Tasks[i] is wf.Tasks[i] because the base mapping keeps order.
func newWorkflowStatusResponse(wf workflow.Workflow) WorkflowStatusResponse {
	base := newWorkflowResponse(wf)
	tasks := make([]WorkflowStatusTaskResponse, 0, len(base.Tasks))
	for i := range base.Tasks {
		tr := WorkflowStatusTaskResponse{TaskResponse: base.Tasks[i]}
		if wf.Tasks[i].State == task.StateSucceeded {
			// Copy the stored bytes unchanged: nil (SQL NULL) is dropped by omitempty, and "null" (JSON null)
			// is kept and encodes as null.
			tr.ResultPayload = wf.Tasks[i].ResultPayload
		}
		tasks = append(tasks, tr)
	}
	return WorkflowStatusResponse{
		ID:             base.ID,
		IdempotencyKey: base.IdempotencyKey,
		Status:         base.Status,
		CreatedAt:      base.CreatedAt,
		UpdatedAt:      base.UpdatedAt,
		Tasks:          tasks,
	}
}

// writeJSON sends v as JSON with status. Set other headers, such as Location, before calling.
// An encode error is only logged, since the status line has already been sent.
func writeJSON(ctx context.Context, w http.ResponseWriter, status int, v any, logger *slog.Logger) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		logger.ErrorContext(ctx, "workflow response: failed to encode", "status", status, "error", err)
	}
}

// writeError writes the error envelope with an empty details object. msg is sent as is, so it
// must already be Client-safe and capped.
func writeError(ctx context.Context, w http.ResponseWriter, status int, code, msg string, logger *slog.Logger) {
	writeJSON(ctx, w, status, ErrorResponse{ErrorCode: code, Message: msg, Details: map[string]any{}}, logger)
}

// capQuotedIdentifiers cuts every double-quoted literal in msg, as written by %q, to
// maxQuotedIdentifierRunes code points plus truncationMark. Only '"' starts a literal:
// strconv.QuotedPrefix would also take ' and `, misreading prose such as "Datastore's".
// A '"' that doesn't start a valid literal, and all other text, are copied unchanged.
func capQuotedIdentifiers(msg string) string {
	var b strings.Builder
	b.Grow(len(msg))
	for i := 0; i < len(msg); {
		if msg[i] != '"' {
			b.WriteByte(msg[i])
			i++
			continue
		}
		lit, err := strconv.QuotedPrefix(msg[i:])
		if err != nil {
			b.WriteByte('"')
			i++
			continue
		}
		b.WriteString(capLiteral(lit))
		i += len(lit)
	}
	return b.String()
}

// capLiteral returns lit unchanged if its value has at most maxQuotedIdentifierRunes code points
// or doesn't unquote. Otherwise it keeps that many code points, adds truncationMark and re-quotes.
func capLiteral(lit string) string {
	s, err := strconv.Unquote(lit)
	if err != nil {
		return lit
	}
	if utf8.RuneCountInString(s) <= maxQuotedIdentifierRunes {
		return lit
	}
	cut := 0
	for range maxQuotedIdentifierRunes {
		_, size := utf8.DecodeRuneInString(s[cut:])
		cut += size
	}
	return strconv.Quote(s[:cut] + truncationMark)
}
