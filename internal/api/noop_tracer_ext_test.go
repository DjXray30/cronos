package api_test

import (
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// noopTracer is the tracer for tests that do not observe spans.
func noopTracer() trace.Tracer { return noop.NewTracerProvider().Tracer("") }
