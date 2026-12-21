package observability

import (
	"context"
	"io"
	"log/slog"
)

type ctxKeyRequestID struct{}

// WithRequestID returns a child context carrying the given server-generated request ID.
func WithRequestID(ctx context.Context, reqID string) context.Context {
	return context.WithValue(ctx, ctxKeyRequestID{}, reqID)
}

// RequestIDFromContext extracts the request ID from ctx, or returns "" if absent.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(ctxKeyRequestID{}).(string); ok {
		return v
	}
	return ""
}

// NewLogger creates a structured JSON logger writing to w at the given level.
// It renames slog's default "time" key to "ts" and attaches service and instance_id.
func NewLogger(w io.Writer, level slog.Level, instanceID string) *slog.Logger {
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				a.Key = "ts"
			}
			return a
		},
	})
	return slog.New(handler).With(
		"service", "routesync",
		"instance_id", instanceID,
	)
}
