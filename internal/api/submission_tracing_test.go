package api

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"cronos/internal/tracing"
	"cronos/internal/workflow"
)

// newRecorderTracer returns a tracer from a Cronos provider that records into the returned recorder.
func newRecorderTracer(t *testing.T) (trace.Tracer, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := tracing.NewTracerProvider("cronos-test", "api", sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tp.Tracer(tracing.ScopeName), rec
}

// spanAttrs returns a span's attributes keyed by name.
func spanAttrs(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	out := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		out[kv.Key] = kv.Value
	}
	return out
}

// timedSubmitter records when its Submit ran.
type timedSubmitter struct {
	fakeSubmitter
	before, after time.Time
}

func (s *timedSubmitter) Submit(ctx context.Context, in workflow.NewWorkflow) (workflow.Workflow, bool, error) {
	s.before = time.Now()
	wf, created, err := s.fakeSubmitter.Submit(ctx, in)
	s.after = time.Now()
	return wf, created, err
}

func onlySpan(t *testing.T, rec *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	ended := rec.Ended()
	if len(ended) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(ended))
	}
	return ended[0]
}

func TestTraceSubmissions_CreatedIsRoot(t *testing.T) {
	t.Parallel()
	tracer, rec := newRecorderTracer(t)
	wf := fullyPopulatedWorkflow()
	fake := &timedSubmitter{fakeSubmitter: fakeSubmitter{wf: wf, created: true}}

	got, created, err := TraceSubmissions(fake, tracer).Submit(context.Background(), workflow.NewWorkflow{IdempotencyKey: validKey})
	if err != nil || !created || got.ID != wf.ID {
		t.Fatalf("Submit = %v, %v, %v", got.ID, created, err)
	}

	span := onlySpan(t, rec)
	hexID := strings.ReplaceAll(wf.ID, "-", "")
	switch {
	case span.Name() != tracing.SpanWorkflowSubmission:
		t.Errorf("name = %q", span.Name())
	case span.SpanKind() != trace.SpanKindInternal:
		t.Errorf("kind = %v", span.SpanKind())
	case span.Parent().IsValid():
		t.Errorf("created submission has parent %v", span.Parent())
	case span.SpanContext().TraceID().String() != hexID:
		t.Errorf("trace ID = %s, want %s", span.SpanContext().TraceID(), hexID)
	case span.SpanContext().SpanID().String() != hexID[16:]:
		t.Errorf("span ID = %s, want %s", span.SpanContext().SpanID(), hexID[16:])
	case span.Status().Code != codes.Unset:
		t.Errorf("status = %v", span.Status())
	case len(span.Links()) != 0:
		t.Errorf("links = %v, want none without a request span", span.Links())
	}
	attrs := spanAttrs(span)
	if len(attrs) != 3 ||
		attrs[tracing.KeyWorkflowID].AsString() != wf.ID ||
		attrs[tracing.KeySubmissionResult].AsString() != tracing.SubmissionCreated ||
		attrs[tracing.KeyTaskCount].AsInt64() != int64(len(wf.Tasks)) {
		t.Errorf("attributes = %v", attrs)
	}
	if span.StartTime().After(fake.before) || span.EndTime().Before(fake.after) {
		t.Errorf("span [%v, %v] does not bracket Submit [%v, %v]", span.StartTime(), span.EndTime(), fake.before, fake.after)
	}
}

func TestTraceSubmissions_Replayed(t *testing.T) {
	t.Parallel()
	// A stored key and a lost insert race both come back from Submit as created == false.
	for _, name := range []string{"stored_key", "lost_race"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tracer, rec := newRecorderTracer(t)
			wf := fullyPopulatedWorkflow()
			fake := &fakeSubmitter{wf: wf, created: false}
			if _, created, err := TraceSubmissions(fake, tracer).Submit(context.Background(), workflow.NewWorkflow{}); err != nil || created {
				t.Fatalf("Submit created=%v err=%v", created, err)
			}
			span := onlySpan(t, rec)
			hexID := strings.ReplaceAll(wf.ID, "-", "")
			if !span.Parent().IsValid() || span.Parent().SpanID().String() != hexID[16:] || !span.Parent().IsRemote() {
				t.Errorf("parent = %v, want the derived root", span.Parent())
			}
			if span.SpanContext().TraceID().String() != hexID {
				t.Errorf("trace ID = %s", span.SpanContext().TraceID())
			}
			if span.SpanContext().SpanID().String() == hexID[16:] {
				t.Error("replay reused the root span ID")
			}
			if got := spanAttrs(span)[tracing.KeySubmissionResult].AsString(); got != tracing.SubmissionReplayed {
				t.Errorf("result = %q", got)
			}
		})
	}
}

func TestTraceSubmissions_LinksRequestSpan(t *testing.T) {
	t.Parallel()
	tracer, rec := newRecorderTracer(t)
	ctx, request := tracer.Start(context.Background(), "request")
	fake := &fakeSubmitter{wf: fullyPopulatedWorkflow(), created: true}
	if _, _, err := TraceSubmissions(fake, tracer).Submit(ctx, workflow.NewWorkflow{}); err != nil {
		t.Fatal(err)
	}
	request.End()
	var sub sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == tracing.SpanWorkflowSubmission {
			sub = s
		}
	}
	if sub == nil {
		t.Fatal("no submission span")
	}
	links := sub.Links()
	if len(links) != 1 || !links[0].SpanContext.Equal(request.SpanContext()) {
		t.Fatalf("links = %v, want one to the request span", links)
	}
	if sub.Parent().IsValid() || sub.SpanContext().TraceID() == request.SpanContext().TraceID() {
		t.Error("created submission joined the request's trace")
	}
}

// errSubmitFailed is the fake submitter's error.
var errSubmitFailed = errors.New("submit failed")

func TestTraceSubmissions_ErrorRecordsNothing(t *testing.T) {
	t.Parallel()
	tracer, rec := newRecorderTracer(t)
	wantErr := errSubmitFailed
	wantWF := workflow.Workflow{ID: "partial"}
	fake := &fakeSubmitter{wf: wantWF, created: true, err: wantErr}
	wf, created, err := TraceSubmissions(fake, tracer).Submit(context.Background(), workflow.NewWorkflow{})
	if err != wantErr || wf.ID != wantWF.ID || !created { //nolint:errorlint,err113 // the same value must come back
		t.Fatalf("Submit = %v, %v, %v; want the fake's results unchanged", wf.ID, created, err)
	}
	if n := len(rec.Ended()) + len(rec.Started()); n != 0 {
		t.Fatalf("%d spans recorded for a failed submission", n)
	}
}

func TestTraceSubmissions_NoSecrets(t *testing.T) {
	t.Parallel()
	tracer, rec := newRecorderTracer(t)
	const sentinel = "SENTINEL-SUBMIT"
	in := workflow.NewWorkflow{
		IdempotencyKey: sentinel + "-KEY",
		Tasks: []workflow.NewTask{{Payload: json.RawMessage(`{"url":"http://` + sentinel +
			`.example/hook","headers":{"X-` + sentinel + `":"` + sentinel + `"},"body":"` + sentinel + `"}`)}},
	}
	wf := fullyPopulatedWorkflow()
	ctx, request := tracer.Start(context.Background(), "request")
	if _, _, err := TraceSubmissions(&fakeSubmitter{wf: wf, created: true}, tracer).Submit(ctx, in); err != nil {
		t.Fatal(err)
	}
	request.End()
	for _, s := range rec.Ended() {
		if s.Name() != tracing.SpanWorkflowSubmission {
			continue
		}
		attrs := spanAttrs(s)
		if len(attrs) != 3 {
			t.Errorf("attributes = %v", attrs)
		}
		var b strings.Builder
		b.WriteString(s.Name() + s.Status().Description)
		for k, v := range attrs {
			b.WriteString(string(k) + v.String())
		}
		for _, l := range s.Links() {
			for _, kv := range l.Attributes {
				b.WriteString(string(kv.Key) + kv.Value.String())
			}
		}
		text := b.String()
		if strings.Contains(text, sentinel) || strings.Contains(text, leaseSecret) || strings.Contains(text, "payload-secret") {
			t.Errorf("secret on span: %s", text)
		}
		if len(s.Events()) != 0 {
			t.Errorf("events = %v", s.Events())
		}
	}
}
