// Package tracingtest provides a fake OTLP/gRPC trace collector shared by tests in cmd/cronos and
// internal/worker. Production code must not import it.
package tracingtest

import (
	"context"
	"encoding/hex"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/grpc"
)

// exportSignalBuffer is the Exported channel's capacity. Once it is full, Export drops the signal
// instead of blocking.
const exportSignalBuffer = 1024

// ReceivedLink is one span link as received, with IDs in lowercase hex.
type ReceivedLink struct {
	TraceID string
	SpanID  string
}

// ReceivedSpan is one span as received. IDs are lowercase hex and attribute values are text, so
// tests can compare plain strings.
type ReceivedSpan struct {
	Name          string
	TraceID       string
	SpanID        string
	ParentSpanID  string
	Kind          int32
	StatusCode    int32
	StatusMessage string
	Attributes    map[string]string
	Resource      map[string]string
	Links         []ReceivedLink
}

// Collector is a plaintext OTLP/gRPC trace service on 127.0.0.1 that records every span it
// receives.
type Collector struct {
	coltracepb.UnimplementedTraceServiceServer

	addr     string
	mu       sync.Mutex
	spans    []ReceivedSpan
	exports  int
	exported chan struct{}
}

// StartCollector starts a Collector on a free 127.0.0.1 port and stops it in tb.Cleanup.
func StartCollector(tb testing.TB) *Collector {
	tb.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("tracingtest: listen: %v", err)
	}
	c := &Collector{addr: ln.Addr().String(), exported: make(chan struct{}, exportSignalBuffer)}
	srv := grpc.NewServer()
	coltracepb.RegisterTraceServiceServer(srv, c)
	served := make(chan struct{})
	go func() {
		defer close(served)
		// After Stop, Serve returns nil, or ErrServerStopped if Stop ran first; neither is a failure.
		if err := srv.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			tb.Errorf("tracingtest: serve: %v", err)
		}
	}()
	tb.Cleanup(func() {
		srv.Stop()
		<-served
	})
	return c
}

// Endpoint returns the collector's OTLP endpoint, "http://127.0.0.1:<port>".
func (c *Collector) Endpoint() string { return "http://" + c.addr }

// Exported receives one value per Export call; values beyond the buffer are dropped.
func (c *Collector) Exported() <-chan struct{} { return c.exported }

// ExportCount returns how many Export calls the collector has received.
func (c *Collector) ExportCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exports
}

// Spans returns a copy of every span received so far, in arrival order.
func (c *Collector) Spans() []ReceivedSpan {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ReceivedSpan, len(c.spans))
	copy(out, c.spans)
	return out
}

// Export implements the OTLP trace service: it records the request's spans, then signals Exported
// without blocking.
func (c *Collector) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	var received []ReceivedSpan
	for _, rs := range req.GetResourceSpans() {
		res := attributeText(rs.GetResource().GetAttributes())
		for _, ss := range rs.GetScopeSpans() {
			for _, s := range ss.GetSpans() {
				rec := ReceivedSpan{
					Name:          s.GetName(),
					TraceID:       hex.EncodeToString(s.GetTraceId()),
					SpanID:        hex.EncodeToString(s.GetSpanId()),
					ParentSpanID:  hex.EncodeToString(s.GetParentSpanId()),
					Kind:          int32(s.GetKind()),
					StatusCode:    int32(s.GetStatus().GetCode()),
					StatusMessage: s.GetStatus().GetMessage(),
					Attributes:    attributeText(s.GetAttributes()),
					Resource:      res,
				}
				for _, l := range s.GetLinks() {
					rec.Links = append(rec.Links, ReceivedLink{
						TraceID: hex.EncodeToString(l.GetTraceId()),
						SpanID:  hex.EncodeToString(l.GetSpanId()),
					})
				}
				received = append(received, rec)
			}
		}
	}
	c.mu.Lock()
	c.spans = append(c.spans, received...)
	c.exports++
	c.mu.Unlock()
	select {
	case c.exported <- struct{}{}:
	default:
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

// attributeText converts OTLP attributes to text: strings as is, ints and bools formatted, and any
// other type in its proto text form.
func attributeText(kvs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		v := kv.GetValue()
		switch x := v.GetValue().(type) {
		case *commonpb.AnyValue_StringValue:
			out[kv.GetKey()] = x.StringValue
		case *commonpb.AnyValue_IntValue:
			out[kv.GetKey()] = strconv.FormatInt(x.IntValue, 10)
		case *commonpb.AnyValue_BoolValue:
			out[kv.GetKey()] = strconv.FormatBool(x.BoolValue)
		default:
			out[kv.GetKey()] = v.String()
		}
	}
	return out
}
