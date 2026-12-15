// Package logging builds the process logger from LOG_LEVEL and LOG_FORMAT and adds trace_id and
// span_id to each entry from the trace context of the context it is logged on.
package logging

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"

	"go.opentelemetry.io/otel/trace"
)

// Top-level entry keys for the W3C hex trace and span IDs. They are reserved: top-level values a
// caller supplies under them are dropped.
const (
	traceIDKey = "trace_id"
	spanIDKey  = "span_id"
)

// The LOG_LEVEL and LOG_FORMAT values New accepts: config's allow-lists, matched exactly, case
// included. slog.Level.UnmarshalText isn't used because it also accepts forms like "WARN" or "info+2".
const (
	levelDebug = "debug"
	levelInfo  = "info"
	levelWarn  = "warn"
	levelError = "error"
	formatJSON = "json"
	formatText = "text"
)

var (
	errUnsupportedLevel  = errors.New("logging: unsupported LOG_LEVEL")
	errUnsupportedFormat = errors.New("logging: unsupported LOG_FORMAT")
)

// New returns a trace-correlating logger (see NewHandler) that writes to w in format "json" or
// "text" at level "debug", "info", "warn" or "error". Any other value is an error that names
// the variable but not the value; nothing falls back to a default.
func New(w io.Writer, level, format string) (*slog.Logger, error) {
	var lvl slog.Level
	switch level {
	case levelDebug:
		lvl = slog.LevelDebug
	case levelInfo:
		lvl = slog.LevelInfo
	case levelWarn:
		lvl = slog.LevelWarn
	case levelError:
		lvl = slog.LevelError
	default:
		return nil, errUnsupportedLevel
	}
	opts := &slog.HandlerOptions{Level: lvl}
	var inner slog.Handler
	switch format {
	case formatJSON:
		inner = slog.NewJSONHandler(w, opts)
	case formatText:
		inner = slog.NewTextHandler(w, opts)
	default:
		return nil, errUnsupportedFormat
	}
	return slog.New(NewHandler(inner)), nil
}

// NewHandler wraps inner so a record logged on a context with a valid trace context (non-zero
// trace and span ID; remote and ended spans count) gets that context's trace_id and span_id.
// They go at the top level right after msg, ahead of every pre-bound and call-site attribute,
// even under WithGroup. Other records get neither field.
//
// Top-level trace_id/span_id supplied by callers or pre-bound attributes are always dropped, so
// each field appears at most once and only ever comes from the context. The handler is
// immutable and safe for concurrent use, and a log call does no I/O beyond inner's.
func NewHandler(inner slog.Handler) slog.Handler {
	return &correlatingHandler{base: inner, plain: inner}
}

// op is one recorded WithAttrs call (group == "", attrs already resolved) or WithGroup call
// (group != "").
type op struct {
	group string
	attrs []slog.Attr
}

// apply replays the recorded call on h.
func (o op) apply(h slog.Handler) slog.Handler {
	if o.group != "" {
		return h.WithGroup(o.group)
	}
	return h.WithAttrs(o.attrs)
}

// correlatingHandler records its WithAttrs/WithGroup calls instead of only applying them. slog
// nests anything bound after WithGroup inside that group, so a traced record binds
// trace_id/span_id on base first and then replays the calls, keeping the fields top level.
type correlatingHandler struct {
	base       slog.Handler // inner as given to NewHandler; traced records rebuild from here
	ops        []op         // WithAttrs/WithGroup calls since base, oldest first
	groupDepth int          // open groups; only at 0 are bound and logged attrs top level
	plain      slog.Handler // base with ops applied, for Enabled and untraced records
}

// Enabled defers to the inner handler; correlation never changes level filtering.
func (h *correlatingHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.plain.Enabled(ctx, l)
}

// WithAttrs returns a handler with as pre-bound, minus top-level trace_id/span_id, or h if nothing
// is left. The kept values are resolved here because the op is replayed for every traced record,
// and a LogValuer must run once, not once per record.
func (h *correlatingHandler) WithAttrs(as []slog.Attr) slog.Handler {
	kept := as
	if h.groupDepth == 0 {
		kept, _ = dropCorrelationKeys(as)
	}
	kept = resolveAttrs(kept)
	if len(kept) == 0 {
		return h
	}
	return h.derive(op{attrs: kept}, 0)
}

// WithGroup returns a handler that nests later attributes under name; an empty name returns h, as
// slog.Handler requires. The correlation fields stay top level regardless.
func (h *correlatingHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return h.derive(op{group: name}, 1)
}

// derive returns a child of h with o appended to ops and applied to plain. Clipping h.ops makes the
// append copy, so children derived from the same parent never share or overwrite a backing array.
func (h *correlatingHandler) derive(o op, depthDelta int) *correlatingHandler {
	return &correlatingHandler{
		base:       h.base,
		ops:        append(slices.Clip(h.ops), o),
		groupDepth: h.groupDepth + depthDelta,
		plain:      o.apply(h.plain),
	}
}

// Handle writes r without any caller-supplied top-level trace_id/span_id, building a new record
// only if something changed, so r is never modified. An untraced record goes through plain; a
// traced one goes through base with the context's IDs bound first and ops replayed after them.
func (h *correlatingHandler) Handle(ctx context.Context, r slog.Record) error {
	rec := r
	if h.groupDepth == 0 && r.NumAttrs() > 0 {
		attrs := make([]slog.Attr, 0, r.NumAttrs())
		r.Attrs(func(a slog.Attr) bool {
			attrs = append(attrs, a)
			return true
		})
		if kept, changed := dropCorrelationKeys(attrs); changed {
			rec = slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
			rec.AddAttrs(kept...)
		}
	}

	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return h.plain.Handle(ctx, rec) //nolint:wrapcheck // a wrapping handler returns inner's error unchanged
	}
	traced := h.base.WithAttrs([]slog.Attr{
		slog.String(traceIDKey, sc.TraceID().String()),
		slog.String(spanIDKey, sc.SpanID().String()),
	})
	for _, o := range h.ops {
		traced = o.apply(traced)
	}
	return traced.Handle(ctx, rec) //nolint:wrapcheck // a wrapping handler returns inner's error unchanged
}

// resolveAttrs returns a copy of attrs with every value resolved, recursing into groups, so the
// result contains no LogValuer and doesn't share the caller's slice.
func resolveAttrs(attrs []slog.Attr) []slog.Attr {
	out := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		a.Value = a.Value.Resolve()
		if a.Value.Kind() == slog.KindGroup {
			a.Value = slog.GroupValue(resolveAttrs(a.Value.Group())...)
		}
		out[i] = a
	}
	return out
}

// dropCorrelationKeys returns a copy of attrs without top-level trace_id/span_id, and whether
// anything was dropped or resolved. Dropped values are never resolved, and other keyed attrs are
// kept as given. slog inlines an empty-key group into its parent, so an empty-key attr is
// resolved once (changed then tells the caller to use the resolved copy) and, if it is a group,
// filtered the same way and dropped when nothing is left.
func dropCorrelationKeys(attrs []slog.Attr) (kept []slog.Attr, changed bool) {
	kept = make([]slog.Attr, 0, len(attrs))
	for _, a := range attrs {
		switch a.Key {
		case traceIDKey, spanIDKey:
			changed = true
		case "":
			changed = true
			a.Value = a.Value.Resolve()
			if a.Value.Kind() == slog.KindGroup {
				inner, _ := dropCorrelationKeys(a.Value.Group())
				if len(inner) == 0 {
					continue
				}
				a.Value = slog.GroupValue(inner...)
			}
			kept = append(kept, a)
		default:
			kept = append(kept, a)
		}
	}
	return kept, changed
}
