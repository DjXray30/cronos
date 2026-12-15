package tracing

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// workflowRootKey is the private context key WorkflowRoot sets. Its value is the ID pair
// idGenerator returns for the next new root span started on that context.
type workflowRootKey struct{}

// workflowRootIDs is the value stored under workflowRootKey: a Workflow's trace and root span IDs.
type workflowRootIDs struct {
	traceID trace.TraceID
	spanID  trace.SpanID
}

const (
	// canonicalUUIDLength is the length of 8-4-4-4-12 UUID text.
	canonicalUUIDLength = 36
	// uuidHexDigits is the number of hex digits in a UUID: two per byte, 16 bytes.
	uuidHexDigits = 2 * len(trace.TraceID{})
	// Indexes of the four hyphens in canonical UUID text.
	hyphen1, hyphen2, hyphen3, hyphen4 = 8, 13, 18, 23
)

// parseWorkflowID decodes canonical 8-4-4-4-12 UUID text, in either case, into the Workflow's trace
// ID (all 16 bytes) and root span ID (bytes 8..15). It reports false for any other text, and when
// either ID would be all zeros, which OTel treats as invalid.
func parseWorkflowID(s string) (trace.TraceID, trace.SpanID, bool) {
	if len(s) != canonicalUUIDLength {
		return trace.TraceID{}, trace.SpanID{}, false
	}
	digits := make([]byte, 0, uuidHexDigits)
	for i := range len(s) {
		c := s[i]
		switch i {
		case hyphen1, hyphen2, hyphen3, hyphen4:
			if c != '-' {
				return trace.TraceID{}, trace.SpanID{}, false
			}
			continue
		}
		if !isHexDigit(c) {
			return trace.TraceID{}, trace.SpanID{}, false
		}
		digits = append(digits, c)
	}
	var tid trace.TraceID
	if _, err := hex.Decode(tid[:], digits); err != nil {
		return trace.TraceID{}, trace.SpanID{}, false
	}
	sid := rootSpanID(tid)
	if !tid.IsValid() || !sid.IsValid() {
		return trace.TraceID{}, trace.SpanID{}, false
	}
	return tid, sid, true
}

func isHexDigit(c byte) bool {
	return ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') || ('A' <= c && c <= 'F')
}

// rootSpanID returns a Workflow root span's ID: bytes 8..15 of its trace ID. In an RFC 9562 UUID,
// byte 8 starts with the non-zero variant bits, so the result is never zero.
func rootSpanID(tid trace.TraceID) trace.SpanID {
	var sid trace.SpanID
	copy(sid[:], tid[8:])
	return sid
}

// WorkflowRoot returns ctx marked so that the next span started on it with trace.WithNewRoot gets
// the Workflow's trace ID and root span ID. If workflowID isn't canonical UUID text yielding two
// valid IDs, ctx is returned unchanged. Use the returned context for that one span start only:
// every new root started on it would get the same IDs.
func WorkflowRoot(ctx context.Context, workflowID string) context.Context {
	tid, sid, ok := parseWorkflowID(workflowID)
	if !ok {
		return ctx
	}
	return context.WithValue(ctx, workflowRootKey{}, workflowRootIDs{traceID: tid, spanID: sid})
}

// WorkflowParent returns ctx with the Workflow's root span as a sampled remote parent, so spans
// started on it join the Workflow's trace. ctx is returned unchanged under the same rule as
// WorkflowRoot. Cancellation, deadline and cause are unaffected.
func WorkflowParent(ctx context.Context, workflowID string) context.Context {
	tid, sid, ok := parseWorkflowID(workflowID)
	if !ok {
		return ctx
	}
	return trace.ContextWithRemoteSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	}))
}

// WorkflowIDFromTraceID turns a Workflow's trace ID back into its workflow_id, as lowercase
// hyphenated UUID text.
func WorkflowIDFromTraceID(id trace.TraceID) string {
	h := hex.EncodeToString(id[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// idGenerator is the sdktrace.IDGenerator every Cronos TracerProvider uses. NewIDs returns the
// Workflow's derived pair when WorkflowRoot marked ctx, and random IDs otherwise; NewSpanID is
// always random.
type idGenerator struct{}

var _ sdktrace.IDGenerator = idGenerator{}

// NewIDs returns the trace ID and span ID for a new root span.
func (idGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	if ids, ok := ctx.Value(workflowRootKey{}).(workflowRootIDs); ok {
		return ids.traceID, ids.spanID
	}
	return randomTraceID(), randomSpanID()
}

// NewSpanID returns a random span ID for a child span.
func (idGenerator) NewSpanID(context.Context, trace.TraceID) trace.SpanID {
	return randomSpanID()
}

// randomTraceID returns a non-zero random trace ID from crypto/rand.
func randomTraceID() trace.TraceID {
	var tid trace.TraceID
	for !tid.IsValid() {
		_, _ = rand.Read(tid[:]) // crypto/rand.Read never returns an error (Go 1.24+)
	}
	return tid
}

// randomSpanID returns a non-zero random span ID from crypto/rand.
func randomSpanID() trace.SpanID {
	var sid trace.SpanID
	for !sid.IsValid() {
		_, _ = rand.Read(sid[:]) // crypto/rand.Read never returns an error (Go 1.24+)
	}
	return sid
}
