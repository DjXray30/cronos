package tracing

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/credentials"
)

// shutdownBound caps the time Provider.Shutdown spends flushing and shutting down. It is fixed, not
// configurable.
const shutdownBound = 500 * time.Millisecond

// defaultOTLPGRPCPort is used when the endpoint has no port; 4317 is the standard OTLP/gRPC port.
const defaultOTLPGRPCPort = "4317"

// serviceNameKey is the standard OTel resource attribute that names the service.
const serviceNameKey = attribute.Key("service.name")

// The shutdown failure log entry: its message, reason field and reason values. Log consumers may
// match on this text, so don't reword it.
const (
	msgShutdownFailed   = "tracing shutdown failed"
	reasonTimeout       = "timeout"
	reasonExportError   = "export_error"
	shutdownReasonField = "reason"
)

// Settings is Start's input: the validated OTEL_EXPORTER_OTLP_ENDPOINT ("" turns export off),
// OTEL_SERVICE_NAME, and the role, "api" or "worker".
type Settings struct {
	Endpoint    string
	ServiceName string
	Role        string
}

// Provider owns the process TracerProvider. Create it with Start and call Shutdown once, after the
// role has returned.
type Provider struct {
	tp *sdktrace.TracerProvider
	// withShutdownBound derives Shutdown's bounded context: a shutdownBound timeout in production.
	// Tests replace it to expire the bound on demand instead of waiting.
	withShutdownBound func(ctx context.Context) (context.Context, context.CancelFunc)
}

// Start installs a discarding OTel error handler and builds the TracerProvider, plus its OTLP/gRPC
// exporter and batch processor unless Endpoint is "". It never dials, so an unreachable collector
// can't make it fail. Endpoint must already be validated, as config.Load does.
func Start(ctx context.Context, s Settings) (*Provider, error) {
	// Discard on purpose: the SDK reports each failed export batch through otel.Handle, whose default
	// writes to stderr. Shutdown reports the final flush itself, and tracing adds no other output.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {}))

	var opts []sdktrace.TracerProviderOption
	if s.Endpoint != "" {
		exp, err := newExporter(ctx, s.Endpoint)
		if err != nil {
			return nil, err
		}
		opts = append(opts, sdktrace.WithBatcher(exp))
	}
	return &Provider{
		tp:                NewTracerProvider(s.ServiceName, s.Role, opts...),
		withShutdownBound: defaultShutdownBound,
	}, nil
}

// defaultShutdownBound is the production withShutdownBound: a shutdownBound timeout on ctx.
func defaultShutdownBound(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, shutdownBound)
}

// NewTracerProvider builds a TracerProvider with Cronos's sampler (always sample), ID generator
// (Workflow root IDs, else random) and resource (service.name, cronos.role). Those three are
// applied after opts, so opts can't override them. Start and tests share it.
func NewTracerProvider(serviceName, role string, opts ...sdktrace.TracerProviderOption) *sdktrace.TracerProvider {
	const cronosOptions = 3 // sampler, ID generator, resource
	all := make([]sdktrace.TracerProviderOption, 0, len(opts)+cronosOptions)
	all = append(all, opts...)
	all = append(all,
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithIDGenerator(idGenerator{}),
		sdktrace.WithResource(resource.NewSchemaless(
			serviceNameKey.String(serviceName),
			KeyRole.String(role),
		)),
	)
	return sdktrace.NewTracerProvider(all...)
}

// Tracer returns the provider's tracer for the "cronos" instrumentation scope.
func (p *Provider) Tracer() trace.Tracer {
	return p.tp.Tracer(ScopeName)
}

// Shutdown flushes and then shuts down the TracerProvider within one 500 ms bound, derived from
// context.WithoutCancel(ctx) so an already cancelled ctx still allows the flush. ForceFlush runs
// first because it returns a buffered span's export error, which Shutdown alone would hand to the
// discarding error handler. On any failure it logs one WARN "tracing shutdown failed" via
// slog.Default, with reason "timeout" if the bound expired, else "export_error". It never logs the
// endpoint or error text and returns nothing, so tracing can't change the exit status.
func (p *Provider) Shutdown(ctx context.Context) {
	boundCtx, cancel := p.withShutdownBound(context.WithoutCancel(ctx))
	flushErr := p.tp.ForceFlush(boundCtx)
	shutdownErr := p.tp.Shutdown(boundCtx)
	timedOut := errors.Is(boundCtx.Err(), context.DeadlineExceeded)
	cancel()
	if flushErr == nil && shutdownErr == nil {
		return
	}
	reason := reasonExportError
	if timedOut {
		reason = reasonTimeout
	}
	slog.Default().Warn(msgShutdownFailed, shutdownReasonField, reason)
}

// newExporter builds the OTLP/gRPC exporter for a validated endpoint, without dialing. The target
// and transport credentials are set explicitly, so the SDK's own OTEL_EXPORTER_OTLP_* variables
// can't change what http (plaintext) and https (verified TLS) mean.
func newExporter(ctx context.Context, endpoint string) (sdktrace.SpanExporter, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("tracing: parse endpoint: %w", err)
	}
	target, useTLS := exporterTarget(u)
	opts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(target)}
	if useTLS {
		opts = append(opts, otlptracegrpc.WithTLSCredentials(credentials.NewTLS(exporterTLSConfig())))
	} else {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	exp, err := otlptracegrpc.New(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("tracing: create exporter: %w", err)
	}
	return exp, nil
}

// exporterTarget returns u's gRPC target as host:port, defaulting to port 4317 and bracketing IPv6
// hosts, and whether u uses https.
func exporterTarget(u *url.URL) (target string, useTLS bool) {
	port := u.Port()
	if port == "" {
		port = defaultOTLPGRPCPort
	}
	return net.JoinHostPort(u.Hostname(), port), u.Scheme == "https"
}

// exporterTLSConfig is the TLS configuration for https endpoints: TLS 1.2 or later, with the server
// verified against the system roots (RootCAs and InsecureSkipVerify left unset).
func exporterTLSConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12}
}
