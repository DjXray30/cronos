package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"cronos/internal/tracing"
)

const (
	callerTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	callerSpanID  = "00f067aa0ba902b7"
	innerRoute    = "GET /test/inner"
	failRoute     = "GET /test/fail"
	limitRoute    = "POST /test/limit"
)

// okPinger is a healthy Datastore.
type okPinger struct{}

func (okPinger) PingContext(context.Context) error { return nil }

// innerProbe records the context the innermost handler saw.
type innerProbe struct {
	mu  sync.Mutex
	ctx context.Context //nolint:containedctx // test probe records the handler's context
}

func (p *innerProbe) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.ctx = r.Context()
		p.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
}

func (p *innerProbe) seen() context.Context {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ctx
}

// tracedChain is the real middleware chain and mux with the production routes over fakes, plus
// test routes, recording spans into rec.
type tracedChain struct {
	handler http.Handler
	rec     *tracetest.SpanRecorder
	probe   *innerProbe
	sub     *fakeSubmitter
}

func newTracedChain(t *testing.T) *tracedChain {
	t.Helper()
	tracer, rec := newRecorderTracer(t)
	return newTracedChainWith(tracer, rec)
}

func newTracedChainWith(tracer trace.Tracer, rec *tracetest.SpanRecorder) *tracedChain {
	logger := slog.New(slog.DiscardHandler)
	probe := &innerProbe{}
	sub := &fakeSubmitter{wf: fullyPopulatedWorkflow(), created: true}
	mux := http.NewServeMux()
	mux.Handle(HealthRoute, NewHealthHandler(okPinger{}, logger))
	mux.Handle(SubmitWorkflowRoute, NewWorkflowHandler(TraceSubmissions(sub, tracer), logger))
	mux.Handle(GetWorkflowRoute, NewGetWorkflowHandler(&fakeWorkflowReader{wf: fullyPopulatedWorkflow()}, nil, logger))
	mux.Handle(innerRoute, probe.handler())
	mux.Handle(failRoute, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	mux.Handle(limitRoute, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	}))
	return &tracedChain{handler: wrapMiddleware(mux, logger, tracer), rec: rec, probe: probe, sub: sub}
}

func (c *tracedChain) serve(req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	c.handler.ServeHTTP(rec, req)
	return rec
}

// serverSpans returns the ended server spans.
func (c *tracedChain) serverSpans() []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range c.rec.Ended() {
		if s.SpanKind() == trace.SpanKindServer {
			out = append(out, s)
		}
	}
	return out
}

func (c *tracedChain) onlyServerSpan(t *testing.T) sdktrace.ReadOnlySpan {
	t.Helper()
	spans := c.serverSpans()
	if len(spans) != 1 {
		t.Fatalf("recorded %d server spans, want 1", len(spans))
	}
	return spans[0]
}

func newReq(t *testing.T, method, target string, body io.Reader) *http.Request {
	t.Helper()
	return httptest.NewRequestWithContext(t.Context(), method, target, body)
}

// spanText concatenates everything a span exposes as text: name, attributes, status, events, links.
func spanText(s sdktrace.ReadOnlySpan) string {
	var b strings.Builder
	b.WriteString(s.Name())
	b.WriteString(s.Status().Description)
	for _, kv := range s.Attributes() {
		b.WriteString(string(kv.Key) + "=" + kv.Value.String())
	}
	for _, e := range s.Events() {
		b.WriteString(e.Name)
	}
	for _, l := range s.Links() {
		for _, kv := range l.Attributes {
			b.WriteString(string(kv.Key) + "=" + kv.Value.String())
		}
	}
	return b.String()
}

func TestOTelSpanCreator_MatchedRoute(t *testing.T) {
	t.Parallel()
	c := newTracedChain(t)
	resp := c.serve(newReq(t, http.MethodGet, "/api/v1/workflows/"+statusID, http.NoBody))
	if resp.Code != http.StatusOK {
		t.Fatalf("status = %d", resp.Code)
	}
	span := c.onlyServerSpan(t)
	if span.Name() != "GET /api/v1/workflows/{id}" {
		t.Errorf("name = %q", span.Name())
	}
	attrs := spanAttrs(span)
	if len(attrs) != 4 ||
		attrs[semconv.HTTPRequestMethodKey].AsString() != http.MethodGet ||
		attrs[semconv.HTTPRouteKey].AsString() != "/api/v1/workflows/{id}" ||
		attrs[semconv.HTTPResponseStatusCodeKey].AsInt64() != http.StatusOK ||
		attrs[tracing.KeyRequestID].AsString() != resp.Header().Get(requestIDHeader) {
		t.Errorf("attributes = %v", attrs)
	}
	if span.Status().Code != codes.Unset || len(span.Events()) != 0 {
		t.Errorf("status = %v, events = %v", span.Status(), span.Events())
	}
	if strings.Contains(spanText(span), statusID) {
		t.Error("raw path on span")
	}
}

func TestOTelSpanCreator_HeadOnGetRoute(t *testing.T) {
	t.Parallel()
	c := newTracedChain(t)
	c.serve(newReq(t, http.MethodHead, "/api/v1/workflows/"+statusID, http.NoBody))
	span := c.onlyServerSpan(t)
	attrs := spanAttrs(span)
	if span.Name() != "HEAD /api/v1/workflows/{id}" || attrs[semconv.HTTPRouteKey].AsString() != "/api/v1/workflows/{id}" ||
		attrs[semconv.HTTPRequestMethodKey].AsString() != http.MethodHead {
		t.Errorf("name = %q, attributes = %v", span.Name(), attrs)
	}
}

func TestOTelSpanCreator_Unmatched(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, method, target string
		status               int
		wantMethod           string
	}{
		{"404", http.MethodGet, "/api/v1/SENTINEL-UNKNOWN", http.StatusNotFound, http.MethodGet},
		{"405", http.MethodDelete, "/api/v1/workflows/SENTINEL-405", http.StatusMethodNotAllowed, http.MethodDelete},
		{"non-standard method", "SENTINELMETHOD", "/api/v1/SENTINEL-X", http.StatusNotFound, otherMethod},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newTracedChain(t)
			resp := c.serve(newReq(t, tc.method, tc.target, http.NoBody))
			if resp.Code != tc.status {
				t.Fatalf("status = %d, want %d", resp.Code, tc.status)
			}
			span := c.onlyServerSpan(t)
			attrs := spanAttrs(span)
			if span.Name() != tracing.SpanUnmatchedRequest {
				t.Errorf("name = %q", span.Name())
			}
			if _, ok := attrs[semconv.HTTPRouteKey]; ok {
				t.Error("unmatched span has http.route")
			}
			if attrs[semconv.HTTPRequestMethodKey].AsString() != tc.wantMethod ||
				attrs[semconv.HTTPResponseStatusCodeKey].AsInt64() != int64(tc.status) {
				t.Errorf("attributes = %v", attrs)
			}
			if strings.Contains(spanText(span), "SENTINEL") || strings.Contains(spanText(span), "/api/v1") {
				t.Errorf("client text on span: %s", spanText(span))
			}
			if span.Status().Code != codes.Unset {
				t.Errorf("4xx status = %v", span.Status())
			}
		})
	}
}

func TestOTelSpanCreator_StatusRules(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		req    func(t *testing.T) *http.Request
		status int
		code   codes.Code
		desc   string
	}{
		{
			"413 still traced", func(t *testing.T) *http.Request {
				t.Helper()
				return newReq(t, http.MethodPost, "/test/limit", http.NoBody)
			},
			http.StatusRequestEntityTooLarge, codes.Unset, "",
		},
		{
			"400 unset", func(t *testing.T) *http.Request {
				t.Helper()
				return newSubmitRequest(t, "", strings.NewReader(validBody))
			},
			http.StatusBadRequest, codes.Unset, "",
		},
		{
			"500 is an error", func(t *testing.T) *http.Request {
				t.Helper()
				return newReq(t, http.MethodGet, "/test/fail", http.NoBody)
			},
			http.StatusInternalServerError, codes.Error, "HTTP 500",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newTracedChain(t)
			resp := c.serve(tc.req(t))
			if resp.Code != tc.status {
				t.Fatalf("status = %d, want %d", resp.Code, tc.status)
			}
			span := c.onlyServerSpan(t)
			if span.Status().Code != tc.code || span.Status().Description != tc.desc {
				t.Errorf("status = %+v, want %v %q", span.Status(), tc.code, tc.desc)
			}
			if got := spanAttrs(span)[semconv.HTTPResponseStatusCodeKey].AsInt64(); got != int64(tc.status) {
				t.Errorf("status attribute = %d", got)
			}
			if len(span.Events()) != 0 {
				t.Errorf("events = %v", span.Events())
			}
		})
	}
}

func TestOTelSpanCreator_SubmissionFailureIs500(t *testing.T) {
	t.Parallel()
	c := newTracedChain(t)
	c.sub.err = errDatastoreDown
	resp := c.serve(newSubmitRequest(t, validKey, strings.NewReader(validBody)))
	if resp.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", resp.Code)
	}
	span := c.onlyServerSpan(t)
	if span.Name() != "POST /api/v1/workflows" || span.Status().Code != codes.Error || span.Status().Description != "HTTP 500" {
		t.Errorf("span = %q %+v", span.Name(), span.Status())
	}
	if len(c.rec.Ended()) != 1 {
		t.Errorf("failed submission recorded %d spans, want only the request span", len(c.rec.Ended()))
	}
}

func TestOTelSpanCreator_OverCapBodyIs413(t *testing.T) {
	if testing.Short() {
		t.Skip("streams 256 MiB")
	}
	t.Parallel()
	c := newTracedChain(t)
	resp := c.serve(newSubmitRequest(t, validKey, overCapBody()))
	if resp.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d", resp.Code)
	}
	span := c.onlyServerSpan(t)
	if span.Status().Code != codes.Unset || spanAttrs(span)[semconv.HTTPResponseStatusCodeKey].AsInt64() != http.StatusRequestEntityTooLarge {
		t.Errorf("span = %+v %v", span.Status(), spanAttrs(span))
	}
}

func TestOTelSpanCreator_TraceContext(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		traceparent string
		tracestate  string
		continued   bool
	}{
		{"valid sampled", "00-" + callerTraceID + "-" + callerSpanID + "-01", "vendor=x", true},
		{"valid unsampled", "00-" + callerTraceID + "-" + callerSpanID + "-00", "", true},
		{"malformed traceparent", "00-zz-" + callerSpanID + "-01", "", false},
		{"malformed tracestate", "00-" + callerTraceID + "-" + callerSpanID + "-01", "=,=,bad key=", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newTracedChain(t)
			req := newReq(t, http.MethodGet, "/test/inner", http.NoBody)
			req.Header.Set("Traceparent", tc.traceparent)
			if tc.tracestate != "" {
				req.Header.Set("Tracestate", tc.tracestate)
			}
			plain := c.serve(newReq(t, http.MethodGet, "/test/inner", http.NoBody))
			c.rec.Reset()
			resp := c.serve(req)
			if resp.Code != plain.Code || resp.Body.String() != plain.Body.String() {
				t.Fatalf("response changed by trace headers: %d %q vs %d %q", resp.Code, resp.Body, plain.Code, plain.Body)
			}
			span := c.onlyServerSpan(t)
			if !span.SpanContext().IsSampled() {
				t.Error("span not sampled")
			}
			gotTrace := span.SpanContext().TraceID().String()
			if tc.continued {
				if gotTrace != callerTraceID || span.Parent().SpanID().String() != callerSpanID || !span.Parent().IsRemote() {
					t.Errorf("trace %s parent %v, want the caller's", gotTrace, span.Parent())
				}
			} else if span.Parent().IsValid() || gotTrace == callerTraceID {
				t.Errorf("malformed traceparent continued: trace %s parent %v", gotTrace, span.Parent())
			}
		})
	}
}

func TestOTelSpanCreator_ActiveOnDownstreamContext(t *testing.T) {
	t.Parallel()
	c := newTracedChain(t)
	c.serve(newReq(t, http.MethodGet, "/test/inner", http.NoBody))
	span := c.onlyServerSpan(t)
	inner := trace.SpanContextFromContext(c.probe.seen())
	if !inner.Equal(span.SpanContext()) {
		t.Fatalf("downstream span context %v, want the server span %v", inner, span.SpanContext())
	}
	if span.Name() != "GET /test/inner" {
		t.Errorf("name = %q", span.Name())
	}
}

func TestOTelSpanCreator_ForgedRequestIDIgnored(t *testing.T) {
	t.Parallel()
	c := newTracedChain(t)
	req := newReq(t, http.MethodGet, "/test/inner", http.NoBody)
	req.Header.Set(requestIDHeader, "SENTINEL-FORGED")
	resp := c.serve(req)
	span := c.onlyServerSpan(t)
	generated := resp.Header().Get(requestIDHeader)
	if generated == "" || generated == "SENTINEL-FORGED" {
		t.Fatalf("response request ID = %q", generated)
	}
	if got := spanAttrs(span)[tracing.KeyRequestID].AsString(); got != generated {
		t.Errorf("cronos.request_id = %q, want the generated %q", got, generated)
	}
	if strings.Contains(spanText(span), "SENTINEL-FORGED") {
		t.Error("forged ID on span")
	}
}

func TestOTelSpanCreator_NoRequestText(t *testing.T) {
	t.Parallel()
	c := newTracedChain(t)
	targets := []struct{ method, target string }{
		{http.MethodGet, "/api/v1/workflows/SENTINEL-SEGMENT?SENTINEL-QK=SENTINEL-QV"},
		{http.MethodGet, "/test/inner?SENTINEL-QK=SENTINEL-QV"},
		{http.MethodPost, "/api/v1/workflows?SENTINEL-QK=SENTINEL-QV"},
	}
	for _, tg := range targets {
		req := newReq(t, tg.method, tg.target, strings.NewReader(`{"tasks":[{"id":"SENTINEL-BODY","payload":{"url":"http://SENTINEL-URL"}}]}`))
		req.Header.Set("Idempotency-Key", validKey)
		req.Header.Set("X-Sentinel-Header", "SENTINEL-HVALUE")
		req.Header.Set("User-Agent", "SENTINEL-UA")
		c.serve(req)
	}
	if n := len(c.serverSpans()); n != len(targets) {
		t.Fatalf("recorded %d server spans, want %d", n, len(targets))
	}
	for _, s := range c.rec.Ended() {
		if text := spanText(s); strings.Contains(text, "SENTINEL") {
			t.Errorf("request text on span %q: %s", s.Name(), text)
		}
	}
}

func TestOTelSpanCreator_StatusQueriesOnlyRequestSpans(t *testing.T) {
	t.Parallel()
	c := newTracedChain(t)
	wfTrace := strings.ReplaceAll(statusID, "-", "")
	for _, target := range []string{"/api/v1/workflows/" + statusID, "/api/v1/health"} {
		c.rec.Reset()
		if resp := c.serve(newReq(t, http.MethodGet, target, http.NoBody)); resp.Code != http.StatusOK {
			t.Fatalf("%s: status = %d", target, resp.Code)
		}
		ended := c.rec.Ended()
		if len(ended) != 1 || ended[0].SpanKind() != trace.SpanKindServer {
			t.Fatalf("%s: recorded %d spans, want exactly the request span", target, len(ended))
		}
		if ended[0].SpanContext().TraceID().String() == wfTrace {
			t.Errorf("%s: request span is in the Workflow's trace", target)
		}
	}
}

func TestOTelSpanCreator_ExportOffStillContinuesContext(t *testing.T) {
	t.Parallel()
	p, err := tracing.Start(context.Background(), tracing.Settings{Endpoint: "", ServiceName: "svc", Role: "api"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Shutdown(context.Background()) })
	c := newTracedChainWith(p.Tracer(), tracetest.NewSpanRecorder())
	req := newReq(t, http.MethodGet, "/test/inner", http.NoBody)
	req.Header.Set("Traceparent", "00-"+callerTraceID+"-"+callerSpanID+"-01")
	c.serve(req)
	inner := trace.SpanContextFromContext(c.probe.seen())
	if !inner.IsValid() || !inner.IsSampled() || inner.TraceID().String() != callerTraceID || inner.SpanID().String() == callerSpanID {
		t.Fatalf("export off: downstream span context %v, want a new span in the caller's trace", inner)
	}
}
