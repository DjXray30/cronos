// Package tracing owns Cronos's OpenTelemetry setup and the rule that ties a Workflow to its trace.
//
// Start builds the process TracerProvider: it samples every span, uses a Workflow-aware ID
// generator, puts service.name and cronos.role on the resource, and exports over OTLP/gRPC unless
// export is off. Provider.Shutdown flushes within a fixed 500 ms.
//
// A Workflow's trace ID is its workflow_id's 16 bytes and its root span ID is bytes 8..15, so any
// process that knows the workflow_id can join the Workflow's trace without stored trace context.
// WorkflowRoot, WorkflowParent and WorkflowIDFromTraceID implement this.
//
// The constants below are the only span names, attribute keys and fixed attribute values Cronos
// uses; call sites use them instead of string literals.
package tracing

import "go.opentelemetry.io/otel/attribute"

// ScopeName is the instrumentation scope name of every Cronos tracer.
const ScopeName = "cronos"

// Span names.
const (
	// SpanWorkflowSubmission is the API span for a stored submission. The one that created the
	// Workflow is the root of the Workflow's trace.
	SpanWorkflowSubmission = "workflow submission"
	// SpanTaskClaim is the Worker span for one claim attempt, whether or not it claimed a Task.
	SpanTaskClaim = "task claim"
	// SpanLeaseRenewal is the Worker span for one Lease renewal.
	SpanLeaseRenewal = "lease renewal"
	// SpanWebhookExecution is the Worker's client span for one webhook execution, covering all its
	// HTTP tries.
	SpanWebhookExecution = "webhook execution"
	// SpanTaskCommit is the Worker span for committing one executed Task's outcome.
	SpanTaskCommit = "task commit"
	// SpanDAGEvaluation is the Worker span for one DAG evaluation, a child of its task commit span.
	SpanDAGEvaluation = "DAG evaluation"
	// SpanUnmatchedRequest is the request span's name when no route matched (404 or 405). It has no
	// method or path, because without a route both are client-chosen text.
	SpanUnmatchedRequest = "HTTP request"
)

// Attribute keys.
const (
	// KeyWorkflowID is the Workflow's id as hyphenated UUID text.
	KeyWorkflowID = attribute.Key("cronos.workflow_id")
	// KeyTaskID is the Task's id.
	KeyTaskID = attribute.Key("cronos.task_id")
	// KeyAttempt is the Task's attempt_count at claim time.
	KeyAttempt = attribute.Key("cronos.attempt")
	// KeyWorkerID is the Worker identity, as stored in tasks.worker_id.
	KeyWorkerID = attribute.Key("cronos.worker_id")
	// KeyOutcome is a lifecycle span's outcome class, the same text as the matching log entry's
	// outcome.
	KeyOutcome = attribute.Key("cronos.outcome")
	// KeyTrigger is what started a claim attempt: wake (a task_eligible notification) or sweep (the
	// fallback timer).
	KeyTrigger = attribute.Key("cronos.trigger")
	// KeyRequestID is the API request ID that RequestIDInjector generated.
	KeyRequestID = attribute.Key("cronos.request_id")
	// KeyCommitPath is which write a commit attempted: success, retry or terminal.
	KeyCommitPath = attribute.Key("cronos.commit.path")
	// KeyEvaluationKind is what a DAG evaluation followed: a Task's success or its terminal failure.
	KeyEvaluationKind = attribute.Key("cronos.evaluation.kind")
	// KeyTasksChanged is how many Tasks a DAG evaluation made Eligible (success) or cascaded to
	// Failed (failure).
	KeyTasksChanged = attribute.Key("cronos.evaluation.tasks_changed")
	// KeyWorkflowSucceeded reports whether a success evaluation completed the Workflow. Failure
	// evaluations don't set it.
	KeyWorkflowSucceeded = attribute.Key("cronos.workflow.succeeded")
	// KeySubmissionResult is whether a submission created or replayed its Workflow.
	KeySubmissionResult = attribute.Key("cronos.submission.result")
	// KeyTaskCount is the number of Tasks in a submitted Workflow.
	KeyTaskCount = attribute.Key("cronos.workflow.task_count")
	// KeyWebhookTries is the number of HTTP tries one webhook execution made, retries included.
	KeyWebhookTries = attribute.Key("cronos.webhook.tries")
	// KeyRole is the resource attribute naming the process role: api or worker.
	KeyRole = attribute.Key("cronos.role")
)

// Values of KeySubmissionResult.
const (
	// SubmissionCreated marks the submission that stored the Workflow.
	SubmissionCreated = "created"
	// SubmissionReplayed marks an idempotent replay that returned an already stored Workflow.
	SubmissionReplayed = "replayed"
)

// Values of KeyEvaluationKind.
const (
	// EvaluationSuccess marks the evaluation after a Task succeeded, which can unlock dependents.
	EvaluationSuccess = "success"
	// EvaluationFailure marks the cascade after a Task failed terminally, which fails its dependents.
	EvaluationFailure = "failure"
)

// Values of KeyCommitPath.
const (
	// CommitPathSuccess marks the commit that writes Succeeded and the result.
	CommitPathSuccess = "success"
	// CommitPathRetry marks the commit that returns the Task to Eligible after a backoff.
	CommitPathRetry = "retry"
	// CommitPathTerminal marks the commit that writes Failed once no attempts remain.
	CommitPathTerminal = "terminal"
)
