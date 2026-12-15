package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/slogtest"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

var (
	traceIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
	spanIDPattern  = regexp.MustCompile(`^[0-9a-f]{16}$`)
)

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

func (b *syncBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

// newDiscardJSON returns a JSON handler that formats every record and drops the bytes. Unlike
// slog.DiscardHandler it resolves values and does the formatting work being measured.
func newDiscardJSON() slog.Handler {
	return slog.NewJSONHandler(io.Discard, nil) //nolint:sloglint // must format records, see doc comment
}

// valuer is a slog.LogValuer backed by a function.
type valuer func() slog.Value

func (v valuer) LogValue() slog.Value { return v() }

// testSpanContext returns a valid, sampled span context whose IDs are derived from n.
func testSpanContext(n byte) trace.SpanContext {
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0xa1, n, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, n},
		SpanID:     trace.SpanID{0xb2, n, 3, 4, 5, 6, 7, n},
		TraceFlags: trace.FlagsSampled,
	})
}

// logContext returns the test's context, carrying sc when traced is true.
func logContext(t *testing.T, traced bool, sc trace.SpanContext) context.Context {
	t.Helper()
	if traced {
		return trace.ContextWithSpanContext(t.Context(), sc)
	}
	return t.Context()
}

// lines splits captured output into non-empty lines.
func lines(b []byte) []string {
	var out []string
	for l := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
		if l != "" {
			out = append(out, l)
		}
	}
	return out
}

// parseJSON parses one JSON log line.
func parseJSON(t *testing.T, line string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatalf("line is not one JSON object: %q: %v", line, err)
	}
	return m
}

// jsonKeys returns the top-level keys of a JSON line in output order, duplicates included.
func jsonKeys(t *testing.T, line string) []string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(line))
	if _, err := dec.Token(); err != nil {
		t.Fatalf("bad JSON line %q: %v", line, err)
	}
	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatalf("bad JSON line %q: %v", line, err)
		}
		key, ok := tok.(string)
		if !ok {
			t.Fatalf("non-string key %v in %q", tok, line)
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			t.Fatalf("bad JSON value in %q: %v", line, err)
		}
		keys = append(keys, key)
	}
	return keys
}

// textKeys returns the keys of a text log line in order. Values in these tests hold no spaces.
func textKeys(line string) []string {
	var keys []string
	for f := range strings.FieldsSeq(line) {
		k, _, _ := strings.Cut(f, "=")
		keys = append(keys, k)
	}
	return keys
}

// textValues maps each key of a text log line to its value.
func textValues(line string) map[string]string {
	m := map[string]string{}
	for f := range strings.FieldsSeq(line) {
		k, v, _ := strings.Cut(f, "=")
		m[k] = v
	}
	return m
}

func count(keys []string, key string) int {
	n := 0
	for _, k := range keys {
		if k == key {
			n++
		}
	}
	return n
}

// assertCorrelated checks that a JSON line carries sc's IDs exactly once each at the top level.
func assertCorrelated(t *testing.T, line string, sc trace.SpanContext) {
	t.Helper()
	keys := jsonKeys(t, line)
	if count(keys, traceIDKey) != 1 || count(keys, spanIDKey) != 1 {
		t.Fatalf("want exactly one trace_id and span_id, got keys %v in %q", keys, line)
	}
	m := parseJSON(t, line)
	tid, _ := m[traceIDKey].(string)
	sid, _ := m[spanIDKey].(string)
	if tid != sc.TraceID().String() || !traceIDPattern.MatchString(tid) {
		t.Errorf("trace_id = %q, want %q", tid, sc.TraceID())
	}
	if sid != sc.SpanID().String() || !spanIDPattern.MatchString(sid) {
		t.Errorf("span_id = %q, want %q", sid, sc.SpanID())
	}
}

// assertUncorrelated checks that a JSON line has no top-level trace_id or span_id.
func assertUncorrelated(t *testing.T, line string) {
	t.Helper()
	keys := jsonKeys(t, line)
	if count(keys, traceIDKey) != 0 || count(keys, spanIDKey) != 0 {
		t.Fatalf("want no trace_id/span_id, got keys %v in %q", keys, line)
	}
}

func TestHandler_Slogtest(t *testing.T) {
	var buf bytes.Buffer
	slogtest.Run(t,
		func(*testing.T) slog.Handler {
			buf.Reset()
			return NewHandler(slog.NewJSONHandler(&buf, nil))
		},
		func(t *testing.T) map[string]any {
			t.Helper()
			ls := lines(buf.Bytes())
			if len(ls) != 1 {
				t.Fatalf("want one line, got %d: %q", len(ls), buf.String())
			}
			return parseJSON(t, ls[0])
		},
	)
}

func TestHandler_Correlation(t *testing.T) {
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(tracetest.NewSpanRecorder()))
	t.Cleanup(func() { _ = tp.Shutdown(context.WithoutCancel(t.Context())) })
	tracer := tp.Tracer("logging-test")

	activeCtx, active := tracer.Start(t.Context(), "active")
	t.Cleanup(func() { active.End() })
	endedCtx, ended := tracer.Start(t.Context(), "ended")
	ended.End()

	remote := testSpanContext(1).WithRemote(true)
	unsampled := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: testSpanContext(2).TraceID(),
		SpanID:  testSpanContext(2).SpanID(),
	})
	detached := context.WithoutCancel(trace.ContextWithSpanContext(t.Context(), testSpanContext(3)))

	zeroTrace := trace.NewSpanContext(trace.SpanContextConfig{SpanID: testSpanContext(4).SpanID(), TraceFlags: trace.FlagsSampled})
	zeroSpan := trace.NewSpanContext(trace.SpanContextConfig{TraceID: testSpanContext(5).TraceID(), TraceFlags: trace.FlagsSampled})

	cases := []struct {
		name  string
		ctx   context.Context //nolint:containedctx // table case holds the context under test
		want  trace.SpanContext
		valid bool
	}{
		{"active span", activeCtx, active.SpanContext(), true},
		{"ended span", endedCtx, ended.SpanContext(), true},
		{"remote only", trace.ContextWithRemoteSpanContext(t.Context(), remote), remote, true},
		{"unsampled", trace.ContextWithSpanContext(t.Context(), unsampled), unsampled, true},
		{"without cancel", detached, testSpanContext(3), true},
		{"no span", t.Context(), trace.SpanContext{}, false},
		{"zero trace id", trace.ContextWithSpanContext(t.Context(), zeroTrace), trace.SpanContext{}, false},
		{"zero span id", trace.ContextWithSpanContext(t.Context(), zeroSpan), trace.SpanContext{}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			slog.New(NewHandler(slog.NewJSONHandler(&buf, nil))).InfoContext(tc.ctx, "m", "k", "v")
			ls := lines(buf.Bytes())
			if len(ls) != 1 {
				t.Fatalf("want one line, got %q", buf.String())
			}
			if tc.valid {
				assertCorrelated(t, ls[0], tc.want)
				return
			}
			assertUncorrelated(t, ls[0])
		})
	}
}

func TestHandler_FieldOrder(t *testing.T) {
	sc := testSpanContext(7)
	ctx := trace.ContextWithSpanContext(t.Context(), sc)
	want := []string{"time", "level", "msg", traceIDKey, spanIDKey, "pre", "call"}

	t.Run("json", func(t *testing.T) {
		var buf bytes.Buffer
		slog.New(NewHandler(slog.NewJSONHandler(&buf, nil))).With("pre", "p").InfoContext(ctx, "m", "call", "c")
		if got := jsonKeys(t, lines(buf.Bytes())[0]); !reflect.DeepEqual(got, want) {
			t.Fatalf("keys = %v, want %v", got, want)
		}
	})
	t.Run("text", func(t *testing.T) {
		var buf bytes.Buffer
		slog.New(NewHandler(slog.NewTextHandler(&buf, nil))).With("pre", "p").InfoContext(ctx, "m", "call", "c")
		line := lines(buf.Bytes())[0]
		if got := textKeys(line); !reflect.DeepEqual(got, want) {
			t.Fatalf("keys = %v, want %v", got, want)
		}
		vals := textValues(line)
		if vals[traceIDKey] != sc.TraceID().String() || vals[spanIDKey] != sc.SpanID().String() {
			t.Fatalf("text ids = %q/%q, want %s/%s", vals[traceIDKey], vals[spanIDKey], sc.TraceID(), sc.SpanID())
		}
	})
}

func TestHandler_DropsCallerCorrelationKeys(t *testing.T) {
	sc := testSpanContext(8)
	for _, traced := range []bool{true, false} {
		t.Run("traced="+strconv.FormatBool(traced), func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(NewHandler(slog.NewJSONHandler(&buf, nil)))
			logger.With(traceIDKey, "pre-forged", spanIDKey, "pre-forged").
				InfoContext(logContext(t, traced, sc), "m", traceIDKey, "forged", spanIDKey, "forged", "k", "v")
			line := lines(buf.Bytes())[0]
			if traced {
				assertCorrelated(t, line, sc)
			} else {
				assertUncorrelated(t, line)
			}
			if m := parseJSON(t, line); m["k"] != "v" {
				t.Errorf("other attrs lost: %q", line)
			}
		})
	}
}

func TestHandler_NestedGroupKeyKept(t *testing.T) {
	sc := testSpanContext(9)
	ctx := trace.ContextWithSpanContext(t.Context(), sc)
	var buf bytes.Buffer
	slog.New(NewHandler(slog.NewJSONHandler(&buf, nil))).WithGroup("req").InfoContext(ctx, "m", traceIDKey, "x")
	line := lines(buf.Bytes())[0]
	assertCorrelated(t, line, sc)
	req, ok := parseJSON(t, line)["req"].(map[string]any)
	if !ok || req[traceIDKey] != "x" {
		t.Fatalf("nested req.trace_id not kept: %q", line)
	}
}

func TestHandler_DerivedLoggersKeepTopLevel(t *testing.T) {
	sc := testSpanContext(10)
	ctx := trace.ContextWithSpanContext(t.Context(), sc)
	derive := map[string]func(*slog.Logger) *slog.Logger{
		"with":                 func(l *slog.Logger) *slog.Logger { return l.With("a", "1") },
		"group":                func(l *slog.Logger) *slog.Logger { return l.WithGroup("g") },
		"group with":           func(l *slog.Logger) *slog.Logger { return l.WithGroup("g").With("a", "1") },
		"with then two groups": func(l *slog.Logger) *slog.Logger { return l.With("a", "1").WithGroup("g").WithGroup("h") },
		"group empty-name":     func(l *slog.Logger) *slog.Logger { return l.WithGroup("") },
		"with forged in group": func(l *slog.Logger) *slog.Logger { return l.WithGroup("g").With(traceIDKey, "nested") },
	}
	for name, d := range derive {
		t.Run(name+"/json", func(t *testing.T) {
			var buf bytes.Buffer
			d(slog.New(NewHandler(slog.NewJSONHandler(&buf, nil)))).InfoContext(ctx, "m", "c", "1")
			line := lines(buf.Bytes())[0]
			assertCorrelated(t, line, sc)
			for _, g := range []string{"g", "h"} {
				if strings.Contains(line, `"`+g+`":{"`+traceIDKey) && name != "with forged in group" {
					t.Errorf("trace_id inside group %s: %q", g, line)
				}
			}
		})
		t.Run(name+"/text", func(t *testing.T) {
			var buf bytes.Buffer
			d(slog.New(NewHandler(slog.NewTextHandler(&buf, nil)))).InfoContext(ctx, "m", "c", "1")
			line := lines(buf.Bytes())[0]
			keys := textKeys(line)
			if count(keys, traceIDKey) != 1 || count(keys, spanIDKey) != 1 {
				t.Fatalf("want top-level trace_id/span_id once, got %v", keys)
			}
			if count(keys, "g.span_id") != 0 || count(keys, "g.h.trace_id") != 0 || count(keys, "g.h.span_id") != 0 {
				t.Errorf("correlation field inside group: %v", keys)
			}
			if vals := textValues(line); vals[traceIDKey] != sc.TraceID().String() {
				t.Errorf("text trace_id = %q", vals[traceIDKey])
			}
		})
	}
}

func TestHandler_SiblingDerivationsDoNotAlias(t *testing.T) {
	sc := testSpanContext(11)
	var buf bytes.Buffer
	// Three With calls leave the ops slice with spare capacity (len 3, cap 4).
	parent := slog.New(NewHandler(slog.NewJSONHandler(&buf, nil))).With("p1", "1").With("p2", "2").With("p3", "3")

	t.Run("with", func(t *testing.T) {
		buf.Reset()
		ctx := logContext(t, true, sc)
		a := parent.With("k", "a")
		_ = parent.With("k", "b")
		a.InfoContext(ctx, "m")
		a.InfoContext(t.Context(), "m")
		for _, l := range lines(buf.Bytes()) {
			if m := parseJSON(t, l); m["k"] != "a" {
				t.Fatalf("sibling overwrote k: %q", l)
			}
		}
	})
	t.Run("group", func(t *testing.T) {
		buf.Reset()
		ctx := logContext(t, true, sc)
		a := parent.WithGroup("ga")
		_ = parent.WithGroup("gb")
		a.InfoContext(ctx, "m", "x", "1")
		a.InfoContext(t.Context(), "m", "x", "1")
		for _, l := range lines(buf.Bytes()) {
			m := parseJSON(t, l)
			if _, ok := m["ga"]; !ok {
				t.Fatalf("sibling overwrote group: %q", l)
			}
		}
	})
	t.Run("caller slice mutated", func(t *testing.T) {
		buf.Reset()
		ctx := logContext(t, true, sc)
		for _, h := range []slog.Handler{NewHandler(slog.NewJSONHandler(&buf, nil)), NewHandler(slog.NewJSONHandler(&buf, nil)).WithGroup("g")} {
			as := []slog.Attr{slog.String("k", "v")}
			derived := slog.New(h.WithAttrs(as))
			as[0] = slog.String("k", "mutated")
			derived.InfoContext(ctx, "m")
			derived.InfoContext(t.Context(), "m")
		}
		for _, l := range lines(buf.Bytes()) {
			if strings.Contains(l, "mutated") {
				t.Fatalf("caller's slice reached derived handler: %q", l)
			}
		}
	})
}

func TestHandler_LogValuerAndInlineGroups(t *testing.T) {
	sc := testSpanContext(12)
	traced := trace.ContextWithSpanContext(t.Context(), sc)
	oneLevel := func() slog.Value {
		return slog.GroupValue(slog.String(traceIDKey, "forged"), slog.String("x", "1"))
	}
	twoLevels := func() slog.Value {
		return slog.GroupValue(slog.Attr{Key: "", Value: slog.GroupValue(
			slog.String(traceIDKey, "forged"), slog.String(spanIDKey, "forged"), slog.String("x", "1"),
		)})
	}
	for _, isTraced := range []bool{true, false} {
		for name, v := range map[string]func() slog.Value{"one level": oneLevel, "two levels": twoLevels} {
			for _, via := range []string{"handle", "withattrs"} {
				t.Run("traced="+strconv.FormatBool(isTraced)+"/"+name+"/"+via, func(t *testing.T) {
					var buf bytes.Buffer
					logger := slog.New(NewHandler(slog.NewJSONHandler(&buf, nil)))
					attr := slog.Any("", valuer(v))
					ctx := logContext(t, isTraced, sc)
					if via == "handle" {
						logger.LogAttrs(ctx, slog.LevelInfo, "m", attr)
					} else {
						logger.With(attr).InfoContext(ctx, "m")
					}
					line := lines(buf.Bytes())[0]
					if isTraced {
						assertCorrelated(t, line, sc)
					} else {
						assertUncorrelated(t, line)
					}
					if strings.Contains(line, "forged") {
						t.Fatalf("inline copy kept: %q", line)
					}
					if m := parseJSON(t, line); m["x"] != "1" {
						t.Fatalf("inline sibling attr lost: %q", line)
					}
				})
			}
		}
	}

	t.Run("valuer under trace_id dropped unresolved", func(t *testing.T) {
		var calls atomic.Int32
		var buf bytes.Buffer
		slog.New(NewHandler(slog.NewJSONHandler(&buf, nil))).InfoContext(traced, "m",
			slog.Any(traceIDKey, valuer(func() slog.Value { calls.Add(1); return slog.StringValue("forged") })))
		line := lines(buf.Bytes())[0]
		assertCorrelated(t, line, sc)
		if calls.Load() != 0 {
			t.Errorf("LogValue called %d times for a dropped key", calls.Load())
		}
	})
	t.Run("valuer under other key kept", func(t *testing.T) {
		var buf bytes.Buffer
		slog.New(NewHandler(slog.NewJSONHandler(&buf, nil))).InfoContext(traced, "m",
			slog.Any("v", valuer(func() slog.Value { return slog.StringValue("hello") })))
		if m := parseJSON(t, lines(buf.Bytes())[0]); m["v"] != "hello" {
			t.Fatalf("v = %v, want hello", m["v"])
		}
	})
	for _, isTraced := range []bool{true, false} {
		t.Run("valuer resolved once/traced="+strconv.FormatBool(isTraced), func(t *testing.T) {
			var calls atomic.Int32
			logger := slog.New(NewHandler(newDiscardJSON()))
			logger.InfoContext(logContext(t, isTraced, sc), "m",
				slog.Any("v", valuer(func() slog.Value { calls.Add(1); return slog.StringValue("x") })),
				slog.Any("", valuer(func() slog.Value { calls.Add(1); return slog.GroupValue(slog.String("y", "1")) })))
			if got := calls.Load(); got != 2 {
				t.Fatalf("LogValue calls = %d, want 2 (one per attr)", got)
			}
		})
	}
	// A With-bound LogValuer is resolved once, when it is bound, not again on each traced call's
	// replay of the derived logger's ops: at the top level, inside a named group value, and after
	// WithGroup.
	derivations := map[string]func(*slog.Logger, slog.Attr) *slog.Logger{
		"top level":     func(l *slog.Logger, a slog.Attr) *slog.Logger { return l.With(a) },
		"in group":      func(l *slog.Logger, a slog.Attr) *slog.Logger { return l.With(slog.Group("g", a)) },
		"after group":   func(l *slog.Logger, a slog.Attr) *slog.Logger { return l.WithGroup("g").With(a) },
		"inline group":  func(l *slog.Logger, a slog.Attr) *slog.Logger { return l.With(slog.Group("", a)) },
		"nested groups": func(l *slog.Logger, a slog.Attr) *slog.Logger { return l.With(slog.Group("g", slog.Group("h", a))) },
	}
	for name, derive := range derivations {
		t.Run("with-bound valuer resolved once/"+name, func(t *testing.T) {
			var calls atomic.Int32
			var buf bytes.Buffer
			attr := slog.Any("v", valuer(func() slog.Value { calls.Add(1); return slog.StringValue("x") }))
			logger := derive(slog.New(NewHandler(slog.NewJSONHandler(&buf, nil))), attr)
			ctx := logContext(t, true, sc)
			logger.InfoContext(ctx, "m")
			logger.InfoContext(ctx, "m")
			logger.InfoContext(t.Context(), "m")
			if got := calls.Load(); got != 1 {
				t.Fatalf("LogValue calls = %d, want 1 (at With only)", got)
			}
			for _, l := range lines(buf.Bytes()) {
				if !strings.Contains(l, `"v":"x"`) {
					t.Fatalf("bound value lost: %q", l)
				}
			}
		})
	}
}

func TestHandler_ConcurrentContexts(t *testing.T) {
	const goroutines = 64
	const perGoroutine = 20
	var buf syncBuffer
	logger := slog.New(NewHandler(slog.NewJSONHandler(&buf, nil)))
	scs := make([]trace.SpanContext, goroutines)
	var wg sync.WaitGroup
	for g := range goroutines {
		scs[g] = testSpanContext(byte(g + 1))
		ctx := trace.ContextWithSpanContext(t.Context(), scs[g])
		wg.Go(func() {
			for range perGoroutine {
				logger.With("w", "1").InfoContext(ctx, "m", "g", g)
			}
		})
	}
	wg.Wait()

	ls := lines(buf.Bytes())
	if len(ls) != goroutines*perGoroutine {
		t.Fatalf("got %d lines, want %d", len(ls), goroutines*perGoroutine)
	}
	for _, l := range ls {
		g, ok := parseJSON(t, l)["g"].(float64)
		if !ok {
			t.Fatalf("missing g: %q", l)
		}
		assertCorrelated(t, l, scs[int(g)])
	}
}

func TestHandler_NoIO(t *testing.T) {
	// No TracerProvider, collector or Datastore: only the context and the writer.
	var buf bytes.Buffer
	logger, err := New(&buf, "debug", "json")
	if err != nil {
		t.Fatal(err)
	}
	sc := testSpanContext(13)
	logger.InfoContext(trace.ContextWithSpanContext(t.Context(), sc), "traced")
	logger.InfoContext(t.Context(), "untraced")
	ls := lines(buf.Bytes())
	if len(ls) != 2 {
		t.Fatalf("want 2 lines, got %q", buf.String())
	}
	assertCorrelated(t, ls[0], sc)
	assertUncorrelated(t, ls[1])
}

func BenchmarkHandler(b *testing.B) {
	traced := trace.ContextWithSpanContext(b.Context(), testSpanContext(14))
	cases := []struct {
		name string
		h    slog.Handler
		ctx  context.Context //nolint:containedctx // table case holds the context under test
	}{
		{"plain", newDiscardJSON(), traced},
		{"untraced", NewHandler(newDiscardJSON()), b.Context()},
		{"traced", NewHandler(newDiscardJSON()), traced},
	}
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			logger := slog.New(c.h)
			b.ReportAllocs()
			for b.Loop() {
				logger.InfoContext(c.ctx, "worker task executed", "task_id", "t", "attempt_count", 1, "outcome", "success")
			}
		})
	}
}

func TestNew_LevelFormatMatrix(t *testing.T) {
	levels := []struct {
		name string
		lvl  slog.Level
	}{{"debug", slog.LevelDebug}, {"info", slog.LevelInfo}, {"warn", slog.LevelWarn}, {"error", slog.LevelError}}
	emitted := []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError}
	for _, lv := range levels {
		for _, format := range []string{"json", "text"} {
			t.Run(lv.name+"/"+format, func(t *testing.T) {
				var buf bytes.Buffer
				logger, err := New(&buf, lv.name, format)
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range emitted {
					logger.Log(t.Context(), e, "entry")
				}
				var want []string
				for _, e := range emitted {
					if e >= lv.lvl {
						want = append(want, e.String())
					}
				}
				ls := lines(buf.Bytes())
				if len(ls) != len(want) {
					t.Fatalf("got %d lines, want %d: %q", len(ls), len(want), buf.String())
				}
				for i, l := range ls {
					var got string
					if format == "json" {
						m := parseJSON(t, l)
						got, _ = m["level"].(string)
					} else {
						if !strings.HasPrefix(l, "time=") || !strings.Contains(l, " msg=") {
							t.Fatalf("not key=value text: %q", l)
						}
						if json.Valid([]byte(l)) {
							t.Fatalf("text line parses as JSON: %q", l)
						}
						got = textValues(l)["level"]
					}
					if got != want[i] {
						t.Errorf("line %d level = %q, want %q", i, got, want[i])
					}
				}
			})
		}
	}
}

func TestNew_InvalidInputs(t *testing.T) {
	cases := []struct{ level, format, names string }{
		{"verbose", "json", "LOG_LEVEL"},
		{"INFO", "json", "LOG_LEVEL"},
		{"warn+2", "json", "LOG_LEVEL"},
		{"", "json", "LOG_LEVEL"},
		{"info", "xml", "LOG_FORMAT"},
		{"info", "JSON", "LOG_FORMAT"},
		{"info", "", "LOG_FORMAT"},
	}
	for i, c := range cases {
		t.Run(strconv.Itoa(i)+"/"+c.level+"/"+c.format, func(t *testing.T) {
			logger, err := New(io.Discard, c.level, c.format)
			if err == nil || logger != nil {
				t.Fatalf("New(%q, %q) = %v, %v; want nil logger and error", c.level, c.format, logger, err)
			}
			if !strings.Contains(err.Error(), c.names) {
				t.Errorf("error %q does not name %s", err, c.names)
			}
			rejected := c.level
			if c.names == "LOG_FORMAT" {
				rejected = c.format
			}
			if rejected != "" && strings.Contains(err.Error(), rejected) {
				t.Errorf("error %q echoes the rejected value %q", err, rejected)
			}
		})
	}
}

func TestNew_DefaultMatchesPlainJSON(t *testing.T) {
	var got, want bytes.Buffer
	logger, err := New(&got, "info", "json")
	if err != nil {
		t.Fatal(err)
	}
	logger.InfoContext(t.Context(), "starting cronos", "role", "api", "n", 3)
	logger.DebugContext(t.Context(), "hidden")
	plain := slog.New(slog.NewJSONHandler(&want, nil))
	plain.InfoContext(t.Context(), "starting cronos", "role", "api", "n", 3)
	plain.DebugContext(t.Context(), "hidden")

	gl, wl := lines(got.Bytes()), lines(want.Bytes())
	if len(gl) != 1 || len(wl) != 1 {
		t.Fatalf("lines: got %q, want %q", got.String(), want.String())
	}
	gm, wm := parseJSON(t, gl[0]), parseJSON(t, wl[0])
	delete(gm, "time")
	delete(wm, "time")
	if !reflect.DeepEqual(gm, wm) {
		t.Fatalf("default output %v differs from plain JSON %v", gm, wm)
	}
	if !reflect.DeepEqual(jsonKeys(t, gl[0]), jsonKeys(t, wl[0])) {
		t.Fatalf("key order differs: %q vs %q", gl[0], wl[0])
	}
}
