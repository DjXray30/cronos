package api

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/trace"

	"cronos/internal/tracing"
	"cronos/internal/workflow"
)

// tracedSubmitter is the WorkflowSubmitter returned by TraceSubmissions.
type tracedSubmitter struct {
	next   WorkflowSubmitter
	tracer trace.Tracer
}

// TraceSubmissions wraps next so each successful Submit records one "workflow submission" span,
// timed to the call. The submission that created the Workflow is the root of its trace (trace ID =
// workflow_id, span ID = bytes 8..15 of it), so a Worker can join the trace from the workflow_id
// alone; a replay is a child of that root. The request span on ctx, if any, is linked rather than
// parented, because it belongs to another trace. Attributes are the workflow_id, the result
// (created or replayed) and the Task count. A failed Submit records nothing, and results and errors
// pass through unchanged. tracer must not be nil.
func TraceSubmissions(next WorkflowSubmitter, tracer trace.Tracer) WorkflowSubmitter {
	return tracedSubmitter{next: next, tracer: tracer}
}

// Submit times next.Submit and records the submission span only if it succeeded.
func (s tracedSubmitter) Submit(ctx context.Context, in workflow.NewWorkflow) (workflow.Workflow, bool, error) {
	start := time.Now()
	wf, created, err := s.next.Submit(ctx, in)
	end := time.Now()
	if err != nil {
		return wf, created, err //nolint:wrapcheck // passed through unchanged for the handler's error mapping
	}
	s.record(ctx, wf, created, start, end)
	return wf, created, nil
}

// record creates the submission span after Submit returns, back-dated to start, because its trace
// ID is the workflow_id, which isn't known earlier. The WorkflowRoot context is used for this one
// span start only: any other new root started on it would get the same IDs.
func (s tracedSubmitter) record(ctx context.Context, wf workflow.Workflow, created bool, start, end time.Time) {
	result := tracing.SubmissionReplayed
	opts := []trace.SpanStartOption{
		trace.WithTimestamp(start),
		trace.WithSpanKind(trace.SpanKindInternal),
	}
	spanCtx := tracing.WorkflowParent(ctx, wf.ID)
	if created {
		result = tracing.SubmissionCreated
		opts = append(opts, trace.WithNewRoot())
		spanCtx = tracing.WorkflowRoot(ctx, wf.ID)
	}
	if request := trace.SpanContextFromContext(ctx); request.IsValid() {
		opts = append(opts, trace.WithLinks(trace.Link{SpanContext: request}))
	}
	opts = append(opts, trace.WithAttributes(
		tracing.KeyWorkflowID.String(wf.ID),
		tracing.KeySubmissionResult.String(result),
		tracing.KeyTaskCount.Int(len(wf.Tasks)),
	))
	_, span := s.tracer.Start(spanCtx, tracing.SpanWorkflowSubmission, opts...)
	span.End(trace.WithTimestamp(end))
}
