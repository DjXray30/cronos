package tracing

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// testWait bounds every wait on a signal; reaching it fails the test.
const testWait = 10 * time.Second

// syncBuffer is a goroutine-safe bytes.Buffer for a captured slog handler.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p) //nolint:wrapcheck // test helper
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureDefaultLog routes slog.Default to a JSON buffer until the test ends.
func captureDefaultLog(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

// logEntries parses the captured JSON lines.
func logEntries(t *testing.T, buf *syncBuffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("bad log line %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

// assertOneShutdownWarn checks the log holds exactly one shutdown entry, with only reason set.
func assertOneShutdownWarn(t *testing.T, buf *syncBuffer, wantReasons ...string) {
	t.Helper()
	entries := logEntries(t, buf)
	if len(entries) != 1 {
		t.Fatalf("got %d log entries, want 1: %s", len(entries), buf.String())
	}
	e := entries[0]
	if e["msg"] != msgShutdownFailed || e["level"] != "WARN" {
		t.Fatalf("entry = %v", e)
	}
	for k := range e {
		switch k {
		case "time", "level", "msg", "reason":
		default:
			t.Fatalf("unexpected attribute %q in %v", k, e)
		}
	}
	for _, r := range wantReasons {
		if e["reason"] == r {
			return
		}
	}
	t.Fatalf("reason = %v, want one of %v", e["reason"], wantReasons)
}

// fakeExporter is a scripted SpanExporter.
type fakeExporter struct {
	exportErr   error
	shutdownErr error
	block       bool
	entered     chan struct{}
	enterOnce   sync.Once
	release     chan struct{}
	exports     atomic.Int32
}

func newFakeExporter() *fakeExporter {
	return &fakeExporter{entered: make(chan struct{}), release: make(chan struct{})}
}

func (e *fakeExporter) ExportSpans(context.Context, []sdktrace.ReadOnlySpan) error {
	e.exports.Add(1)
	e.enterOnce.Do(func() { close(e.entered) })
	if e.block {
		<-e.release
	}
	return e.exportErr
}

func (e *fakeExporter) Shutdown(context.Context) error { return e.shutdownErr }

// manualDeadline is a context whose Done the test closes; Err then reports DeadlineExceeded.
type manualDeadline struct {
	done  chan struct{}
	fired atomic.Bool
}

func newManualDeadline() *manualDeadline { return &manualDeadline{done: make(chan struct{})} }

func (m *manualDeadline) fire() {
	m.fired.Store(true)
	close(m.done)
}

func (m *manualDeadline) Deadline() (time.Time, bool) { return time.Time{}, false }
func (m *manualDeadline) Done() <-chan struct{}       { return m.done }
func (m *manualDeadline) Value(any) any               { return nil }
func (m *manualDeadline) Err() error {
	if m.fired.Load() {
		return context.DeadlineExceeded
	}
	return nil
}

// newProviderWith builds a Provider around exp with the production bound unless bound is given.
func newProviderWith(exp sdktrace.SpanExporter, bound func(context.Context) (context.Context, context.CancelFunc)) *Provider {
	if bound == nil {
		bound = defaultShutdownBound
	}
	return &Provider{
		tp:                NewTracerProvider("svc", "api", sdktrace.WithBatcher(exp)),
		withShutdownBound: bound,
	}
}

// expiredBound is a shutdown bound that has already expired.
func expiredBound(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, time.Now().Add(-time.Second))
}

func endOneSpan(p *Provider) {
	_, span := p.Tracer().Start(context.Background(), "s")
	span.End()
}

// Errors the failing exporters return; their text must never reach the log.
var (
	errExportSentinel = errors.New("export failed SENTINEL")
	errCloseSentinel  = errors.New("close failed SENTINEL")
)

// listenLocal listens on 127.0.0.1:0.
func listenLocal(t *testing.T) (net.Listener, error) {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	return ln, nil
}

// closedPort returns a TCP port on 127.0.0.1 that nothing listens on.
func closedPort(t *testing.T) string {
	t.Helper()
	ln, err := listenLocal(t)
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	_ = ln.Close()
	return port
}

func TestProvider_ExportOffRecordsValidIDsWithoutConnecting(t *testing.T) {
	captureDefaultLog(t)
	ln, err := listenLocal(t)
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int32
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			c, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			accepted.Add(1)
			_ = c.Close()
		}
	}()
	// An SDK that read its own variables would export here.
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://"+ln.Addr().String())
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://"+ln.Addr().String())

	p, err := Start(context.Background(), Settings{Endpoint: "", ServiceName: "svc", Role: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	_, span := p.Tracer().Start(context.Background(), "s")
	sc := span.SpanContext()
	span.End()
	if !sc.TraceID().IsValid() || !sc.SpanID().IsValid() || !sc.IsSampled() {
		t.Fatalf("span context = %v, want valid and sampled", sc)
	}
	p.Shutdown(context.Background())
	_ = ln.Close()
	<-acceptDone
	if n := accepted.Load(); n != 0 {
		t.Fatalf("%d connections accepted with export off", n)
	}
}

func TestProvider_AlwaysSamples(t *testing.T) {
	t.Parallel()
	rec := tracetest.NewSpanRecorder()
	tp := NewTracerProvider("svc", "api", sdktrace.WithSpanProcessor(rec))
	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, Remote: true, // not sampled
	})
	_, span := tp.Tracer(ScopeName).Start(trace.ContextWithRemoteSpanContext(context.Background(), parent), "child")
	span.End()
	ended := rec.Ended()
	if len(ended) != 1 || !ended[0].SpanContext().IsSampled() {
		t.Fatalf("unsampled parent's child not recorded and sampled: %v", ended)
	}
}

func TestProvider_Resource(t *testing.T) {
	t.Parallel()
	rec := tracetest.NewSpanRecorder()
	tp := NewTracerProvider("my-service", "worker", sdktrace.WithSpanProcessor(rec))
	_, span := tp.Tracer(ScopeName).Start(context.Background(), "s")
	span.End()
	attrs := map[attribute.Key]string{}
	for _, kv := range rec.Ended()[0].Resource().Attributes() {
		attrs[kv.Key] = kv.Value.String()
	}
	if attrs["service.name"] != "my-service" || attrs[KeyRole] != "worker" {
		t.Fatalf("resource = %v", attrs)
	}
}

func TestShutdown_TimeoutLogsOnce(t *testing.T) {
	buf := captureDefaultLog(t)
	exp := newFakeExporter()
	exp.block = true
	t.Cleanup(func() { close(exp.release) })
	deadline := newManualDeadline()
	p := newProviderWith(exp, func(context.Context) (context.Context, context.CancelFunc) {
		return deadline, func() {}
	})
	endOneSpan(p)

	returned := make(chan struct{})
	go func() {
		defer close(returned)
		p.Shutdown(context.Background())
	}()
	select {
	case <-exp.entered:
	case <-time.After(testWait):
		t.Fatal("exporter never entered ExportSpans")
	}
	deadline.fire()
	select {
	case <-returned:
	case <-time.After(testWait):
		t.Fatal("Shutdown did not return after the bound fired")
	}
	assertOneShutdownWarn(t, buf, reasonTimeout)
}

func TestShutdown_ExportErrorLogsOnce(t *testing.T) {
	cases := []struct {
		name        string
		span        bool
		exportErr   error
		shutdownErr error
	}{
		{"buffered_span_export_fails", true, errExportSentinel, nil},
		{"exporter_shutdown_fails", false, nil, errCloseSentinel},
		{"both_fail", true, errExportSentinel, errCloseSentinel},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureDefaultLog(t)
			exp := newFakeExporter()
			exp.exportErr, exp.shutdownErr = tc.exportErr, tc.shutdownErr
			p := newProviderWith(exp, nil)
			if tc.span {
				endOneSpan(p)
			}
			p.Shutdown(context.Background())
			assertOneShutdownWarn(t, buf, reasonExportError)
			if strings.Contains(buf.String(), "SENTINEL") {
				t.Fatalf("error text logged: %s", buf.String())
			}
		})
	}
}

func TestShutdown_ExporterDeadlineIsExportError(t *testing.T) {
	buf := captureDefaultLog(t)
	exp := newFakeExporter()
	exp.shutdownErr = fmt.Errorf("rpc: %w", context.DeadlineExceeded)
	deadline := newManualDeadline() // never fired
	p := newProviderWith(exp, func(context.Context) (context.Context, context.CancelFunc) {
		return deadline, func() {}
	})
	p.Shutdown(context.Background())
	assertOneShutdownWarn(t, buf, reasonExportError)
}

func TestShutdown_CleanLogsNothing(t *testing.T) {
	buf := captureDefaultLog(t)
	exp := newFakeExporter()
	p := newProviderWith(exp, nil)
	endOneSpan(p)
	p.Shutdown(context.Background())
	if out := buf.String(); out != "" {
		t.Fatalf("clean shutdown logged: %s", out)
	}
	if exp.exports.Load() == 0 {
		t.Fatal("buffered span was not flushed")
	}
}

func TestShutdown_NoEndpointInLog(t *testing.T) {
	buf := captureDefaultLog(t)
	port := closedPort(t)
	p, err := Start(context.Background(), Settings{Endpoint: "http://127.0.0.1:" + port, ServiceName: "svc", Role: "api"})
	if err != nil {
		t.Fatal(err)
	}
	p.withShutdownBound = expiredBound
	endOneSpan(p)
	p.Shutdown(context.Background())
	assertOneShutdownWarn(t, buf, reasonTimeout, reasonExportError)
	if out := buf.String(); strings.Contains(out, port) || strings.Contains(out, "127.0.0.1") {
		t.Fatalf("endpoint in log: %s", out)
	}
}

func TestExporterTarget_DefaultPort(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in, target string
		tls        bool
	}{
		{"http://127.0.0.1", "127.0.0.1:4317", false},
		{"https://collector", "collector:4317", true},
		{"http://[::1]", "[::1]:4317", false},
		{"http://collector:9999", "collector:9999", false},
		{"https://collector:443/", "collector:443", true},
	}
	for _, tc := range cases {
		u, err := url.Parse(tc.in)
		if err != nil {
			t.Fatal(err)
		}
		target, useTLS := exporterTarget(u)
		if target != tc.target || useTLS != tc.tls {
			t.Errorf("exporterTarget(%s) = %s, %v; want %s, %v", tc.in, target, useTLS, tc.target, tc.tls)
		}
	}
}

// acceptOne accepts one connection on ln and delivers it (or closes the channel on failure).
func acceptOne(t *testing.T, ln net.Listener) <-chan net.Conn {
	t.Helper()
	ch := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			close(ch)
			return
		}
		ch <- c
	}()
	return ch
}

// flushInBackground runs ForceFlush on a goroutine under a context cancelled at test end.
func flushInBackground(t *testing.T, p *Provider) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = p.tp.ForceFlush(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		p.withShutdownBound = expiredBound
		p.Shutdown(context.Background())
	})
}

func TestNewExporter_HTTPIsPlaintext(t *testing.T) {
	captureDefaultLog(t)
	ln, err := listenLocal(t)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	conns := acceptOne(t, ln)

	p, err := Start(context.Background(), Settings{Endpoint: "http://" + ln.Addr().String(), ServiceName: "svc", Role: "api"})
	if err != nil {
		t.Fatal(err)
	}
	endOneSpan(p)
	flushInBackground(t, p)

	var conn net.Conn
	select {
	case conn = <-conns:
	case <-time.After(testWait):
		t.Fatal("exporter never connected")
	}
	if conn == nil {
		t.Fatal("accept failed")
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(testWait))
	preface := []byte("PRI * HTTP/2.0")
	got := make([]byte, len(preface))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, preface) {
		t.Fatalf("first bytes %q, want the HTTP/2 preface %q", got, preface)
	}
}

// selfSignedCert returns a certificate for 127.0.0.1 that no system root signs.
func selfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "cronos-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// peekedConn replays bytes buffered by r before reading the rest of Conn.
type peekedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c peekedConn) Read(p []byte) (int, error) { return c.r.Read(p) } //nolint:wrapcheck // test helper

func TestNewExporter_HTTPSVerifiedDespiteInsecureEnv(t *testing.T) {
	captureDefaultLog(t)
	t.Setenv("OTEL_EXPORTER_OTLP_INSECURE", "true")
	ln, err := listenLocal(t)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	conns := acceptOne(t, ln)

	p, err := Start(context.Background(), Settings{Endpoint: "https://" + ln.Addr().String(), ServiceName: "svc", Role: "api"})
	if err != nil {
		t.Fatal(err)
	}
	endOneSpan(p)
	flushInBackground(t, p)

	var conn net.Conn
	select {
	case conn = <-conns:
	case <-time.After(testWait):
		t.Fatal("exporter never connected")
	}
	if conn == nil {
		t.Fatal("accept failed")
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(testWait))
	r := bufio.NewReader(conn)
	first, err := r.Peek(1)
	if err != nil {
		t.Fatal(err)
	}
	if first[0] != 0x16 {
		t.Fatalf("first byte = %#x, want 0x16 (TLS handshake)", first[0])
	}
	srv := tls.Server(peekedConn{Conn: conn, r: r}, &tls.Config{
		Certificates: []tls.Certificate{selfSignedCert(t)},
		MinVersion:   tls.VersionTLS12,
	})
	if err := srv.HandshakeContext(t.Context()); err == nil {
		t.Fatal("handshake succeeded: the client did not verify the server certificate")
	}

	cfg := exporterTLSConfig()
	if cfg.MinVersion != tls.VersionTLS12 || cfg.InsecureSkipVerify || cfg.RootCAs != nil {
		t.Fatalf("TLS config = %+v", cfg)
	}
}

func TestStart_UnreachableEndpoint(t *testing.T) {
	captureDefaultLog(t)
	p, err := Start(context.Background(), Settings{Endpoint: "http://127.0.0.1:" + closedPort(t), ServiceName: "svc", Role: "worker"})
	if err != nil || p == nil {
		t.Fatalf("Start = %v, %v; want a provider and nil", p, err)
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		endOneSpan(p)
	}()
	select {
	case <-ended:
	case <-time.After(testWait):
		t.Fatal("span end blocked")
	}
	p.withShutdownBound = expiredBound
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		p.Shutdown(context.Background())
	}()
	select {
	case <-returned:
	case <-time.After(testWait):
		t.Fatal("Shutdown blocked past an expired bound")
	}
}
