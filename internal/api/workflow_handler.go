package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"cronos/internal/workflow"
)

// SubmitWorkflowRoute is the ServeMux pattern for Workflow submission. Because it names the
// method, ServeMux itself answers other methods on the path with 405 and an Allow header.
const SubmitWorkflowRoute = "POST /api/v1/workflows"

// workflowsPath is the prefix of a new Workflow's Location header, /api/v1/workflows/{id}.
// Keep it in step with the route that serves a single Workflow.
const workflowsPath = "/api/v1/workflows/"

// msgOutcomeUnknown is the message of every 500; the cause, which may hold internal detail, is
// only logged. A failure can follow a successful COMMIT, so the Workflow may exist. Retrying with
// the same key settles it (200 if it was stored, 201 if not); a new key could create a duplicate.
const msgOutcomeUnknown = "the submission could not be completed; its outcome is unknown, retry with the same Idempotency-Key"

// WorkflowSubmitter is what the handler needs from the service, so tests can use a fake;
// *workflow.Service satisfies it. created is true only when this call committed a new Workflow
// (201), and false for a key already stored, including by a concurrent request (200).
// A *workflow.ValidationError means 400; any other error means the outcome is unknown (500).
type WorkflowSubmitter interface {
	Submit(ctx context.Context, in workflow.NewWorkflow) (workflow.Workflow, bool, error)
}

// NewWorkflowHandler returns the SubmitWorkflowRoute handler. It checks the Idempotency-Key
// header and the body before calling s, so malformed requests never reach the Datastore, then
// answers 201 with Location for a new Workflow, 200 for a stored key, 400 or 413 for a rejected
// request, and 500 when the outcome is unknown (logged once with the request ID).
// It relies on the standard middleware for the body cap and request ID, and passes the request
// context to s so a disconnected Client cancels the Datastore work.
//
//	@Summary		Submit a Workflow
//	@Description	Stores a Workflow of Tasks and their prerequisites, idempotently by Idempotency-Key.
//	@Description	Tasks without prerequisites become Eligible on commit. For a key already stored, the body must
//	@Description	still be well-formed but is otherwise ignored, and the Workflow's current state is returned with 200.
//	@Tags			workflows
//	@Accept			json
//	@Produce		json
//	@Param			Idempotency-Key	header		string						true	"UUID in the 36-character hyphenated form, any case"
//	@Param			request			body		api.SubmitWorkflowRequest	true	"The Workflow's Tasks"
//	@Success		201				{object}	api.WorkflowResponse		"Workflow created"
//	@Success		200				{object}	api.WorkflowResponse		"Workflow already stored under this key"
//	@Header			201				{string}	Location					"/api/v1/workflows/{id}"
//	@Failure		400				{object}	api.ErrorResponse			"Malformed request, or Workflow rejected (invalid graph, cycle, payload too large or unstorable)"
//	@Failure		413				{object}	api.ErrorResponse			"Request body exceeds 256 MiB"
//	@Failure		500				{object}	api.ErrorResponse			"Outcome unknown; retry with the same Idempotency-Key"
//	@Router			/api/v1/workflows [post]
func NewWorkflowHandler(s WorkflowSubmitter, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		in, status, reqErr := readSubmission(r)
		if reqErr != nil {
			writeError(ctx, w, status, codeBadRequest, capQuotedIdentifiers(reqErr.Error()), logger)
			return
		}

		wf, created, err := s.Submit(ctx, in)
		if err != nil {
			writeSubmitError(ctx, w, err, logger)
			return
		}
		if created {
			w.Header().Set("Location", workflowsPath+wf.ID)
			writeJSON(ctx, w, http.StatusCreated, newWorkflowResponse(wf), logger)
			return
		}
		writeJSON(ctx, w, http.StatusOK, newWorkflowResponse(wf), logger)
	})
}

// readSubmission reads the body to its end or the cap before reporting anything, so an over-cap
// body always gets 413, even when the header or JSON is bad. The header is parsed first only to
// decide whether to buffer: with an invalid header the body is drained unbuffered. Failures are
// reported in FR-005a order: body too large (413), unreadable body, header, body content (400).
// On success the status is unused and the returned NewWorkflow carries the lowercased key.
func readSubmission(r *http.Request) (workflow.NewWorkflow, int, error) {
	key, keyErr := parseIdempotencyKey(r.Header.Values("Idempotency-Key"))

	var body []byte
	var readErr error
	if keyErr == nil {
		body, readErr = io.ReadAll(r.Body)
	} else {
		_, readErr = io.Copy(io.Discard, r.Body)
	}

	var maxErr *http.MaxBytesError
	switch {
	case errors.As(readErr, &maxErr):
		return workflow.NewWorkflow{}, http.StatusRequestEntityTooLarge,
			&requestError{reason: fmt.Sprintf("request body exceeds %d bytes", maxErr.Limit)}
	case readErr != nil:
		return workflow.NewWorkflow{}, http.StatusBadRequest, &requestError{reason: "request body could not be read"}
	case keyErr != nil:
		return workflow.NewWorkflow{}, http.StatusBadRequest, keyErr
	}

	in, err := decodeSubmission(body)
	if err != nil {
		return workflow.NewWorkflow{}, http.StatusBadRequest, err
	}
	in.IdempotencyKey = key
	return in, http.StatusOK, nil
}

// writeSubmitError maps a Submit error. A *workflow.ValidationError is a 400 with its Reason,
// identifiers capped, and a code chosen by kind: cycle-detected; invalid-graph for structure,
// node-count and depth failures; bad-request for payload size and storability. errors.Is finds
// the kind because ValidationError unwraps to it. Any other error may hold internal detail, so it
// is logged once with the request ID and answered with the fixed 500.
func writeSubmitError(ctx context.Context, w http.ResponseWriter, err error, logger *slog.Logger) {
	var verr *workflow.ValidationError
	if !errors.As(err, &verr) {
		logger.ErrorContext(ctx, "workflow submission failed", "request_id", RequestIDFromContext(ctx), "error", err)
		writeError(ctx, w, http.StatusInternalServerError, codeInternalError, msgOutcomeUnknown, logger)
		return
	}
	code := codeBadRequest
	switch {
	case errors.Is(err, workflow.ErrCycleDetected):
		code = codeCycleDetected
	case errors.Is(err, workflow.ErrInvalidGraph),
		errors.Is(err, workflow.ErrMaxNodeCountExceeded),
		errors.Is(err, workflow.ErrMaxDepthExceeded):
		code = codeInvalidGraph
	}
	writeError(ctx, w, http.StatusBadRequest, code, capQuotedIdentifiers(verr.Reason), logger)
}
