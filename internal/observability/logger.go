package observability

import (
	"io"
	"log/slog"
)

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
