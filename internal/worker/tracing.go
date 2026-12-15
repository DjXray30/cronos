package worker

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"cronos/internal/tracing"
)

// This file holds the Worker's lifecycle spans: claim, renewal, execution, commit and DAG
// evaluation. Spans carry only identifiers and outcome classes, never a payload, URL, header, body
// or Lease token. They record no error events, and an error status's description is always
// redacted text.

// renewalOutcome is the result of one Lease renewal, recorded as cronos.outcome on its span.
type renewalOutcome string

const (
	// renewalRenewed: exactly one row matched, so the Lease was extended.
	renewalRenewed renewalOutcome = "renewed"
	// renewalLeaseLost: no row matched, so this Worker no longer holds the Lease.
	renewalLeaseLost renewalOutcome = "lease_lost"
	// renewalFailed: the renewal returned an error or overran its bound.
	renewalFailed renewalOutcome = "failed"
	// renewalCancelled: the heartbeat context ended first, so the renewal's result is ignored.
	renewalCancelled renewalOutcome = "cancelled"
)

// dagEvaluationFailed is the fixed status description of a failed DAG evaluation span. The
// evaluation code has no redactor, so the redacted cause goes on the parent commit span instead.
const dagEvaluationFailed = "DAG evaluation failed"

// spanTracer returns the tracer Init stored. A Daemon that skipped Init has none and gets a noop
// tracer, so its claim attempt still reports failed instead of panicking.
func (d *Daemon) spanTracer() trace.Tracer {
	if d.tracer == nil {
		return noop.NewTracerProvider().Tracer(tracing.ScopeName)
	}
	return d.tracer
}

// taskAttributes returns the identifiers every Task-scoped Worker span carries: Worker identity,
// workflow_id, task_id and the attempt_count at claim time.
func (d *Daemon) taskAttributes(task claimedTask) []attribute.KeyValue {
	return []attribute.KeyValue{
		tracing.KeyWorkerID.String(d.workerIdentity),
		tracing.KeyWorkflowID.String(task.workflowID),
		tracing.KeyTaskID.String(task.id),
		tracing.KeyAttempt.Int(task.attemptCount),
	}
}

// recordClaimSpan records a finished claim attempt as one "task claim" span with its real start and
// end. A claimed span is a child of the Workflow's root; any other outcome starts its own trace and
// carries no Task identifiers. Only failed sets error status, and not once the attempt context has
// ended, since that is a shutdown.
//
// It returns the context to log the attempt on. For a claimed Task that is attemptCtx with the
// claim span attached, so the entry carries the claim span's IDs. Otherwise it is attemptCtx
// unchanged, so the entry stays uncorrelated even though the span roots a trace of its own. Only
// a value is added, so cancellation, deadline and cause remain attemptCtx's.
func (d *Daemon) recordClaimSpan(attemptCtx context.Context, source triggerSource, outcome claimOutcome,
	task claimedTask, err error, start, end time.Time,
) context.Context {
	opts := []trace.SpanStartOption{trace.WithTimestamp(start)}
	spanCtx := attemptCtx
	var attrs []attribute.KeyValue
	if outcome == claimOutcomeClaimed {
		spanCtx = tracing.WorkflowParent(attemptCtx, task.workflowID)
		attrs = d.taskAttributes(task)
	} else {
		opts = append(opts, trace.WithNewRoot())
		attrs = []attribute.KeyValue{tracing.KeyWorkerID.String(d.workerIdentity)}
	}
	attrs = append(attrs,
		tracing.KeyTrigger.String(string(source)),
		tracing.KeyOutcome.String(string(outcome)),
	)
	opts = append(opts, trace.WithAttributes(attrs...))
	_, span := d.spanTracer().Start(spanCtx, tracing.SpanTaskClaim, opts...)
	if outcome == claimOutcomeFailed && err != nil && attemptCtx.Err() == nil {
		span.SetStatus(codes.Error, d.redactError(err))
	}
	span.End(trace.WithTimestamp(end))
	if outcome == claimOutcomeClaimed {
		return trace.ContextWithSpan(attemptCtx, span)
	}
	return attemptCtx
}

// startRenewalSpan starts one "lease renewal" span on the heartbeat context. Every identifier is
// set at start, so code under it can read the Task from the active span.
//
//nolint:spancheck // endRenewalSpan ends it once the renewal returns
func (d *Daemon) startRenewalSpan(ctx context.Context, hb heartbeat) (context.Context, trace.Span) {
	spanCtx, span := d.spanTracer().Start(ctx, tracing.SpanLeaseRenewal, trace.WithAttributes(
		tracing.KeyWorkerID.String(d.workerIdentity),
		tracing.KeyWorkflowID.String(hb.workflowID),
		tracing.KeyTaskID.String(hb.lease.taskID),
		tracing.KeyAttempt.Int(hb.attemptCount),
	))
	return spanCtx, span
}

// endRenewalSpan records outcome and ends span. Only renewalFailed sets error status.
func (d *Daemon) endRenewalSpan(span trace.Span, outcome renewalOutcome, err error) {
	span.SetAttributes(tracing.KeyOutcome.String(string(outcome)))
	if outcome == renewalFailed && err != nil {
		span.SetStatus(codes.Error, d.redactError(err))
	}
	span.End()
}

// startExecutionSpan starts the client span covering every HTTP try of one webhook execution.
//
//nolint:spancheck // endExecutionSpan ends it once the execution returns
func (d *Daemon) startExecutionSpan(ctx context.Context, task claimedTask) (context.Context, trace.Span) {
	spanCtx, span := d.spanTracer().Start(ctx, tracing.SpanWebhookExecution,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(d.taskAttributes(task)...))
	return spanCtx, span
}

// endExecutionSpan records the outcome, the try count and, when the last response was fully
// received, its status code, then ends span. Either failure outcome sets error status with the
// redacted reason.
func (d *Daemon) endExecutionSpan(span trace.Span, result executionResult) {
	attrs := []attribute.KeyValue{
		tracing.KeyOutcome.String(string(result.outcome)),
		tracing.KeyWebhookTries.Int(result.tries),
	}
	if result.statusCode != 0 {
		attrs = append(attrs, semconv.HTTPResponseStatusCodeKey.Int(result.statusCode))
	}
	span.SetAttributes(attrs...)
	switch result.outcome {
	case executionPermanentFailure, executionTransientFailure:
		description := ""
		if result.reason != nil {
			description = d.redactError(result.reason)
		}
		span.SetStatus(codes.Error, description)
	case executionSucceeded, executionCancelled:
	}
	span.End()
}

// commitPathName returns p's cronos.commit.path value, or "" for commitPathNone, which never gets a
// span.
func commitPathName(p commitPath) string {
	switch p {
	case commitPathSuccess:
		return tracing.CommitPathSuccess
	case commitPathRetry:
		return tracing.CommitPathRetry
	case commitPathTerminal:
		return tracing.CommitPathTerminal
	case commitPathNone:
		return ""
	default:
		return ""
	}
}

// startCommitSpan starts one "task commit" span on commitCtx, so the span covers only the bounded
// commit.
//
//nolint:spancheck // endCommitSpan ends it once the commit returns
func (d *Daemon) startCommitSpan(commitCtx context.Context, claimed claimedTask, path commitPath) (context.Context, trace.Span) {
	attrs := append(d.taskAttributes(claimed), tracing.KeyCommitPath.String(commitPathName(path)))
	spanCtx, span := d.spanTracer().Start(commitCtx, tracing.SpanTaskCommit, trace.WithAttributes(attrs...))
	return spanCtx, span
}

// endCommitSpan records the outcome and ends span. Only commitFailed sets error status, and not
// once attemptCtx has ended: cancellation by the drain bound is an expected shutdown.
func (d *Daemon) endCommitSpan(attemptCtx context.Context, span trace.Span, outcome commitOutcome, err error) {
	span.SetAttributes(tracing.KeyOutcome.String(string(outcome)))
	if outcome == commitFailed && err != nil && attemptCtx.Err() == nil {
		span.SetStatus(codes.Error, d.redactError(err))
	}
	span.End()
}

// startDAGSpan starts one "DAG evaluation" span as a child of the commit span on ctx. It takes its
// tracer from that span, so the commit functions need no tracer; without a recording span on ctx,
// that tracer is a noop. workflow_id comes from the trace ID, which equals it by construction.
//
//nolint:spancheck // endDAGSpan ends it once the evaluation returns
func (l lease) startDAGSpan(ctx context.Context, kind string) (context.Context, trace.Span) {
	parent := trace.SpanFromContext(ctx)
	attrs := []attribute.KeyValue{
		tracing.KeyWorkerID.String(l.workerIdentity),
		tracing.KeyTaskID.String(l.taskID),
		tracing.KeyEvaluationKind.String(kind),
	}
	if tid := parent.SpanContext().TraceID(); tid.IsValid() {
		attrs = append(attrs, tracing.KeyWorkflowID.String(tracing.WorkflowIDFromTraceID(tid)))
	}
	tracer := parent.TracerProvider().Tracer(tracing.ScopeName)
	spanCtx, span := tracer.Start(ctx, tracing.SpanDAGEvaluation, trace.WithAttributes(attrs...))
	return spanCtx, span
}

// endDAGSpan records how many Tasks changed and, for a success evaluation, whether the Workflow
// succeeded, then ends span. An error sets the fixed error status unless it is a cancellation.
func endDAGSpan(span trace.Span, tasksChanged int64, workflowSucceeded *bool, err error) {
	attrs := []attribute.KeyValue{tracing.KeyTasksChanged.Int64(tasksChanged)}
	if workflowSucceeded != nil {
		attrs = append(attrs, tracing.KeyWorkflowSucceeded.Bool(*workflowSucceeded))
	}
	span.SetAttributes(attrs...)
	if err != nil && !errors.Is(err, context.Canceled) {
		span.SetStatus(codes.Error, dagEvaluationFailed)
	}
	span.End()
}
