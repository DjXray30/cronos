package api

import (
	"fmt"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"cronos/internal/tracing"
)

// otherMethod is recorded as http.request.method for any method outside the nine standard ones,
// as the OTel HTTP semantic conventions require. It keeps client-chosen text off spans.
const otherMethod = "_OTHER"

// traceContext extracts the caller's W3C traceparent/tracestate. It is used directly rather than
// through otel.GetTextMapPropagator, so request tracing doesn't depend on global setup.
var traceContext = propagation.TraceContext{}

// OTelSpanCreator wraps next in one server span per request, active on the request's context. It
// continues the caller's W3C trace context; a missing or malformed traceparent starts a new trace.
// The span is named after next returns, since only then has ServeMux recorded the matched pattern:
// a routed request becomes "<method> <route>" with http.route, and an unmatched one (404, 405)
// keeps the fixed name "HTTP request". Attributes are http.request.method (or _OTHER),
// http.response.status_code and cronos.request_id, which RequestIDInjector must already have set.
// A 5xx status sets error status "HTTP <code>". The path, query, headers and body are never
// recorded. tracer must not be nil.
func OTelSpanCreator(tracer trace.Tracer, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := traceContext.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := tracer.Start(ctx, tracing.SpanUnmatchedRequest, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()

		req := r.WithContext(ctx)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, req)

		method := normalizedMethod(r.Method)
		attrs := []attribute.KeyValue{
			semconv.HTTPRequestMethodKey.String(method),
			semconv.HTTPResponseStatusCodeKey.Int(rec.status),
			tracing.KeyRequestID.String(RequestIDFromContext(r.Context())),
		}
		// Read Pattern from req, not r: ServeMux sets it on the request it was handed.
		if route := patternPath(req.Pattern); route != "" {
			span.SetName(method + " " + route)
			attrs = append(attrs, semconv.HTTPRouteKey.String(route))
		}
		span.SetAttributes(attrs...)
		if rec.status >= http.StatusInternalServerError {
			span.SetStatus(codes.Error, fmt.Sprintf("HTTP %d", rec.status))
		}
	})
}

// normalizedMethod returns m if it is one of the nine standard HTTP methods (case-sensitive), else
// _OTHER.
func normalizedMethod(m string) string {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete,
		http.MethodConnect, http.MethodOptions, http.MethodTrace, http.MethodPatch:
		return m
	default:
		return otherMethod
	}
}

// patternPath returns a ServeMux pattern without its optional "METHOD " prefix
// ("POST /v1/workflows" gives "/v1/workflows"). It returns "" when no route matched.
func patternPath(pattern string) string {
	if _, path, found := strings.Cut(pattern, " "); found {
		return path
	}
	return pattern
}
