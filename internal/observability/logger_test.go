package observability_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/rsnishanth/routesync/internal/observability"
)

func TestNewLogger_FieldsAndTimestampKey(t *testing.T) {
	var buf bytes.Buffer
	logger := observability.NewLogger(&buf, slog.LevelInfo, "inst-uuid-test")
	logger.Info("hello")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("invalid json log line: %v (%s)", err, buf.String())
	}
	if _, ok := entry["ts"]; !ok {
		t.Errorf("expected ts field, got keys: %v", entry)
	}
	if _, ok := entry["time"]; ok {
		t.Errorf("did not expect default time field in log output: %v", entry)
	}
	if entry["service"] != "routesync" {
		t.Errorf("expected service=routesync, got %v", entry["service"])
	}
	if entry["instance_id"] != "inst-uuid-test" {
		t.Errorf("expected instance_id=inst-uuid-test, got %v", entry["instance_id"])
	}
}
