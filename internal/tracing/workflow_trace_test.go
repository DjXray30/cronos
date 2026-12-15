package tracing

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const testWorkflowID = "0b9c6f2e-4a7d-4c1e-9f3a-2d5e8b7c6a10"

func newRecordingProvider(t *testing.T) (*sdktrace.TracerProvider, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := NewTracerProvider("test", "api", sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tp, rec
}

func TestWorkflowTrace_RootIDs(t *testing.T) {
	t.Parallel()
	tp, _ := newRecordingProvider(t)
	tracer := tp.Tracer(ScopeName)

	_, span := tracer.Start(WorkflowRoot(context.Background(), testWorkflowID), "root", trace.WithNewRoot())
	span.End()
	sc := span.SpanContext()
	wantTrace := strings.ReplaceAll(testWorkflowID, "-", "")
	if got := sc.TraceID().String(); got != wantTrace {
		t.Fatalf("trace ID = %s, want %s", got, wantTrace)
	}
	if got, want := sc.SpanID().String(), wantTrace[16:]; got != want {
		t.Fatalf("span ID = %s, want %s", got, want)
	}

	_, plain := tracer.Start(context.Background(), "plain")
	plain.End()
	psc := plain.SpanContext()
	if !psc.TraceID().IsValid() || !psc.SpanID().IsValid() {
		t.Fatalf("plain span has invalid IDs: %v", psc)
	}
	if psc.TraceID() == sc.TraceID() {
		t.Fatal("plain span reused the Workflow trace ID")
	}
}

func TestWorkflowTrace_Parent(t *testing.T) {
	t.Parallel()
	tp, rec := newRecordingProvider(t)
	tracer := tp.Tracer(ScopeName)

	type causeKey struct{}
	cause := context.Canceled
	base, cancel := context.WithCancelCause(context.WithValue(context.Background(), causeKey{}, 1))
	base, cancelDeadline := context.WithDeadline(base, time.Now().Add(time.Hour))
	defer cancelDeadline()
	ctx := WorkflowParent(base, testWorkflowID)

	parent := trace.SpanContextFromContext(ctx)
	wantTrace := strings.ReplaceAll(testWorkflowID, "-", "")
	if parent.TraceID().String() != wantTrace || parent.SpanID().String() != wantTrace[16:] {
		t.Fatalf("parent = %v", parent)
	}
	if !parent.IsRemote() || !parent.IsSampled() {
		t.Fatalf("parent remote=%v sampled=%v, want both true", parent.IsRemote(), parent.IsSampled())
	}

	_, span := tracer.Start(ctx, "child")
	span.End()
	ended := rec.Ended()
	if len(ended) != 1 || !ended[0].Parent().Equal(parent) {
		t.Fatalf("child parent = %v, want %v", ended[0].Parent(), parent)
	}

	if ctx.Done() != base.Done() {
		t.Fatal("Done channel changed")
	}
	bd, _ := base.Deadline()
	cd, _ := ctx.Deadline()
	if !bd.Equal(cd) {
		t.Fatal("deadline changed")
	}
	cancel(cause)
	if !errors.Is(ctx.Err(), base.Err()) || !errors.Is(context.Cause(ctx), context.Cause(base)) {
		t.Fatal("Err or Cause changed")
	}
	if ctx.Value(causeKey{}) != 1 {
		t.Fatal("existing value lost")
	}
}

func TestWorkflowTrace_InvalidID(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"no hyphens":        strings.ReplaceAll(testWorkflowID, "-", ""),
		"misplaced hyphens": "0b9c6f2e4-a7d-4c1e-9f3a-2d5e8b7c6a10",
		"wrong length":      testWorkflowID + "0",
		"short":             testWorkflowID[:35],
		"non-hex digit":     "0b9c6f2e-4a7d-4c1e-9f3a-2d5e8b7c6a1g",
		"all zero":          "00000000-0000-0000-0000-000000000000",
		"zero tail":         "0b9c6f2e-4a7d-4c1e-0000-000000000000",
		"empty":             "",
	}
	for name, id := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			if got := WorkflowRoot(ctx, id); got != ctx {
				t.Error("WorkflowRoot changed ctx")
			}
			if got := WorkflowParent(ctx, id); got != ctx {
				t.Error("WorkflowParent changed ctx")
			}
		})
	}
}

func TestWorkflowTrace_UppercaseAccepted(t *testing.T) {
	t.Parallel()
	ctx := WorkflowParent(context.Background(), strings.ToUpper(testWorkflowID))
	if !trace.SpanContextFromContext(ctx).IsValid() {
		t.Fatal("uppercase UUID text rejected")
	}
}

func TestWorkflowTrace_IDRoundTrip(t *testing.T) {
	t.Parallel()
	tid, _, ok := parseWorkflowID(strings.ToUpper(testWorkflowID))
	if !ok {
		t.Fatal("parse failed")
	}
	if got := WorkflowIDFromTraceID(tid); got != testWorkflowID {
		t.Fatalf("WorkflowIDFromTraceID = %s, want %s", got, testWorkflowID)
	}
}
