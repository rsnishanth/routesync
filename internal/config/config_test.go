package config_test

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/rsnishanth/routesync/internal/config"
)

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

func baseEnv() map[string]string {
	return map[string]string{
		"POSTGRES_DSN":     "postgres://user:pass@127.0.0.1:5432/routesync?sslmode=disable",
		"REDIS_ADDR":       "127.0.0.1:6379",
		"AUTH_HMAC_SECRET": "0123456789abcdef0123456789abcdef",
	}
}

func TestLoadFrom_Defaults(t *testing.T) {
	cfg, err := config.LoadFrom(mapLookup(baseEnv()))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.HTTPPort != 8080 {
		t.Errorf("expected HTTPPort 8080, got %d", cfg.HTTPPort)
	}
	if cfg.HTTPAddr() != ":8080" {
		t.Errorf("expected HTTPAddr :8080, got %q", cfg.HTTPAddr())
	}
	if cfg.MetricsPort != 9090 {
		t.Errorf("expected MetricsPort 9090, got %d", cfg.MetricsPort)
	}
	if cfg.MetricsAddr() != ":9090" {
		t.Errorf("expected MetricsAddr :9090, got %q", cfg.MetricsAddr())
	}
	if cfg.ShutdownTimeout != 15*time.Second {
		t.Errorf("expected ShutdownTimeout 15s, got %s", cfg.ShutdownTimeout)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("expected LogLevel info, got %s", cfg.LogLevel)
	}
	if cfg.StaleDriverTTL != 30*time.Second {
		t.Errorf("expected StaleDriverTTL 30s, got %s", cfg.StaleDriverTTL)
	}
	if cfg.ReconcileInterval != 10*time.Second {
		t.Errorf("expected ReconcileInterval 10s, got %s", cfg.ReconcileInterval)
	}
	if cfg.LocationRateLimitRPS != 2 {
		t.Errorf("expected LocationRateLimitRPS 2, got %d", cfg.LocationRateLimitRPS)
	}
	if cfg.LocationRateLimitBurst != 5 {
		t.Errorf("expected LocationRateLimitBurst 5, got %d", cfg.LocationRateLimitBurst)
	}
	if cfg.LocationMaxBatch != 50 {
		t.Errorf("expected LocationMaxBatch 50, got %d", cfg.LocationMaxBatch)
	}
	if cfg.RedisOpTimeout != 50*time.Millisecond {
		t.Errorf("expected RedisOpTimeout 50ms, got %s", cfg.RedisOpTimeout)
	}
	if cfg.DBQueryTimeout != 500*time.Millisecond {
		t.Errorf("expected DBQueryTimeout 500ms, got %s", cfg.DBQueryTimeout)
	}
	if cfg.DBConnectTimeout != 5*time.Second {
		t.Errorf("expected DBConnectTimeout 5s, got %s", cfg.DBConnectTimeout)
	}
	if cfg.PoolAcquireTimeout != 150*time.Millisecond {
		t.Errorf("expected PoolAcquireTimeout 150ms, got %s", cfg.PoolAcquireTimeout)
	}
	if cfg.MatchRadiusKM != 5 {
		t.Errorf("expected MatchRadiusKM 5, got %v", cfg.MatchRadiusKM)
	}
	if cfg.MatchRadiusExpandedKM != 10 {
		t.Errorf("expected MatchRadiusExpandedKM 10, got %v", cfg.MatchRadiusExpandedKM)
	}
	if cfg.MatchCandidateCount != 25 {
		t.Errorf("expected MatchCandidateCount 25, got %d", cfg.MatchCandidateCount)
	}
	if cfg.OfferTTL != 30*time.Second {
		t.Errorf("expected OfferTTL 30s, got %s", cfg.OfferTTL)
	}
	if cfg.MaxMatchAttempts != 3 {
		t.Errorf("expected MaxMatchAttempts 3, got %d", cfg.MaxMatchAttempts)
	}
	if cfg.OfferReaperInterval != 5*time.Second {
		t.Errorf("expected OfferReaperInterval 5s, got %s", cfg.OfferReaperInterval)
	}
	if cfg.MaxInflightMatches != 200 {
		t.Errorf("expected MaxInflightMatches 200, got %d", cfg.MaxInflightMatches)
	}
	if cfg.IdempotencyTTL != 24*time.Hour {
		t.Errorf("expected IdempotencyTTL 24h, got %s", cfg.IdempotencyTTL)
	}
	if cfg.WSSendBuffer != 64 {
		t.Errorf("expected WSSendBuffer 64, got %d", cfg.WSSendBuffer)
	}
	if cfg.WSPingInterval != 20*time.Second {
		t.Errorf("expected WSPingInterval 20s, got %s", cfg.WSPingInterval)
	}
	if cfg.WSPongTimeout != 30*time.Second {
		t.Errorf("expected WSPongTimeout 30s, got %s", cfg.WSPongTimeout)
	}
	if cfg.WSTicketTTL != 30*time.Second {
		t.Errorf("expected WSTicketTTL 30s, got %s", cfg.WSTicketTTL)
	}
	if cfg.OutboxBatch != 100 {
		t.Errorf("expected OutboxBatch 100, got %d", cfg.OutboxBatch)
	}
	if cfg.OutboxPollInterval != 200*time.Millisecond {
		t.Errorf("expected OutboxPollInterval 200ms, got %s", cfg.OutboxPollInterval)
	}
}

func TestLoadFrom_CustomValues(t *testing.T) {
	env := baseEnv()
	env["HTTP_PORT"] = "8081"
	env["METRICS_PORT"] = "9191"
	env["SHUTDOWN_TIMEOUT"] = "30s"
	env["LOG_LEVEL"] = "DEBUG"
	env["STALE_DRIVER_TTL"] = "45s"
	env["RECONCILE_INTERVAL"] = "15s"
	env["LOCATION_RATE_LIMIT_RPS"] = "4"
	env["LOCATION_RATE_LIMIT_BURST"] = "10"
	env["LOCATION_MAX_BATCH"] = "25"
	env["REDIS_OP_TIMEOUT"] = "75ms"
	env["DB_QUERY_TIMEOUT"] = "750ms"
	env["DB_CONNECT_TIMEOUT"] = "8s"
	env["POOL_ACQUIRE_TIMEOUT"] = "250ms"
	env["MATCH_RADIUS_KM"] = "3.5"
	env["MATCH_RADIUS_EXPANDED_KM"] = "12"
	env["MATCH_CANDIDATE_COUNT"] = "40"
	env["OFFER_TTL"] = "45s"
	env["MAX_MATCH_ATTEMPTS"] = "4"
	env["OFFER_REAPER_INTERVAL"] = "2s"
	env["MAX_INFLIGHT_MATCHES"] = "50"
	env["IDEMPOTENCY_TTL"] = "12h"
	env["WS_SEND_BUFFER"] = "128"
	env["WS_PING_INTERVAL"] = "15s"
	env["WS_PONG_TIMEOUT"] = "25s"
	env["WS_TICKET_TTL"] = "45s"
	env["OUTBOX_BATCH"] = "50"
	env["OUTBOX_POLL_INTERVAL"] = "100ms"

	cfg, err := config.LoadFrom(mapLookup(env))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.HTTPPort != 8081 {
		t.Errorf("expected HTTPPort 8081, got %d", cfg.HTTPPort)
	}
	if cfg.MetricsPort != 9191 {
		t.Errorf("expected MetricsPort 9191, got %d", cfg.MetricsPort)
	}
	if cfg.ShutdownTimeout != 30*time.Second {
		t.Errorf("expected ShutdownTimeout 30s, got %s", cfg.ShutdownTimeout)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("expected LogLevel debug, got %s", cfg.LogLevel)
	}
	if cfg.StaleDriverTTL != 45*time.Second {
		t.Errorf("expected StaleDriverTTL 45s, got %s", cfg.StaleDriverTTL)
	}
	if cfg.ReconcileInterval != 15*time.Second {
		t.Errorf("expected ReconcileInterval 15s, got %s", cfg.ReconcileInterval)
	}
	if cfg.LocationRateLimitRPS != 4 {
		t.Errorf("expected LocationRateLimitRPS 4, got %d", cfg.LocationRateLimitRPS)
	}
	if cfg.LocationRateLimitBurst != 10 {
		t.Errorf("expected LocationRateLimitBurst 10, got %d", cfg.LocationRateLimitBurst)
	}
	if cfg.LocationMaxBatch != 25 {
		t.Errorf("expected LocationMaxBatch 25, got %d", cfg.LocationMaxBatch)
	}
	if cfg.RedisOpTimeout != 75*time.Millisecond {
		t.Errorf("expected RedisOpTimeout 75ms, got %s", cfg.RedisOpTimeout)
	}
	if cfg.DBQueryTimeout != 750*time.Millisecond {
		t.Errorf("expected DBQueryTimeout 750ms, got %s", cfg.DBQueryTimeout)
	}
	if cfg.DBConnectTimeout != 8*time.Second {
		t.Errorf("expected DBConnectTimeout 8s, got %s", cfg.DBConnectTimeout)
	}
	if cfg.PoolAcquireTimeout != 250*time.Millisecond {
		t.Errorf("expected PoolAcquireTimeout 250ms, got %s", cfg.PoolAcquireTimeout)
	}
	if cfg.MatchRadiusKM != 3.5 {
		t.Errorf("expected MatchRadiusKM 3.5, got %v", cfg.MatchRadiusKM)
	}
	if cfg.MatchRadiusExpandedKM != 12 {
		t.Errorf("expected MatchRadiusExpandedKM 12, got %v", cfg.MatchRadiusExpandedKM)
	}
	if cfg.MatchCandidateCount != 40 {
		t.Errorf("expected MatchCandidateCount 40, got %d", cfg.MatchCandidateCount)
	}
	if cfg.OfferTTL != 45*time.Second {
		t.Errorf("expected OfferTTL 45s, got %s", cfg.OfferTTL)
	}
	if cfg.MaxMatchAttempts != 4 {
		t.Errorf("expected MaxMatchAttempts 4, got %d", cfg.MaxMatchAttempts)
	}
	if cfg.OfferReaperInterval != 2*time.Second {
		t.Errorf("expected OfferReaperInterval 2s, got %s", cfg.OfferReaperInterval)
	}
	if cfg.MaxInflightMatches != 50 {
		t.Errorf("expected MaxInflightMatches 50, got %d", cfg.MaxInflightMatches)
	}
	if cfg.IdempotencyTTL != 12*time.Hour {
		t.Errorf("expected IdempotencyTTL 12h, got %s", cfg.IdempotencyTTL)
	}
	if cfg.WSSendBuffer != 128 {
		t.Errorf("expected WSSendBuffer 128, got %d", cfg.WSSendBuffer)
	}
	if cfg.WSPingInterval != 15*time.Second {
		t.Errorf("expected WSPingInterval 15s, got %s", cfg.WSPingInterval)
	}
	if cfg.WSPongTimeout != 25*time.Second {
		t.Errorf("expected WSPongTimeout 25s, got %s", cfg.WSPongTimeout)
	}
	if cfg.WSTicketTTL != 45*time.Second {
		t.Errorf("expected WSTicketTTL 45s, got %s", cfg.WSTicketTTL)
	}
	if cfg.OutboxBatch != 50 {
		t.Errorf("expected OutboxBatch 50, got %d", cfg.OutboxBatch)
	}
	if cfg.OutboxPollInterval != 100*time.Millisecond {
		t.Errorf("expected OutboxPollInterval 100ms, got %s", cfg.OutboxPollInterval)
	}
}

func TestLoadFrom_RequiredMissing(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		wantContain string
	}{
		{
			name:        "missing POSTGRES_DSN",
			env:         map[string]string{"REDIS_ADDR": "127.0.0.1:6379", "AUTH_HMAC_SECRET": "0123456789abcdef0123456789abcdef"},
			wantContain: "POSTGRES_DSN is required",
		},
		{
			name:        "blank POSTGRES_DSN",
			env:         map[string]string{"POSTGRES_DSN": "   ", "REDIS_ADDR": "127.0.0.1:6379", "AUTH_HMAC_SECRET": "0123456789abcdef0123456789abcdef"},
			wantContain: "POSTGRES_DSN is required",
		},
		{
			name:        "missing REDIS_ADDR",
			env:         map[string]string{"POSTGRES_DSN": "postgres://u:p@127.0.0.1:5432/db", "AUTH_HMAC_SECRET": "0123456789abcdef0123456789abcdef"},
			wantContain: "REDIS_ADDR is required",
		},
		{
			name:        "missing AUTH_HMAC_SECRET",
			env:         map[string]string{"POSTGRES_DSN": "postgres://u:p@127.0.0.1:5432/db", "REDIS_ADDR": "127.0.0.1:6379"},
			wantContain: "AUTH_HMAC_SECRET is required",
		},
		{
			name:        "short AUTH_HMAC_SECRET",
			env:         map[string]string{"POSTGRES_DSN": "postgres://u:p@127.0.0.1:5432/db", "REDIS_ADDR": "127.0.0.1:6379", "AUTH_HMAC_SECRET": "short-secret"},
			wantContain: "AUTH_HMAC_SECRET must be at least 32 bytes",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.LoadFrom(mapLookup(tc.env))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantContain)
			}
			if !strings.Contains(err.Error(), tc.wantContain) {
				t.Fatalf("expected error containing %q, got %q", tc.wantContain, err.Error())
			}
		})
	}
}

func TestLoadFrom_InvalidValues(t *testing.T) {
	tests := []struct {
		name        string
		key         string
		value       string
		wantContain string
	}{
		{name: "non-numeric HTTP_PORT", key: "HTTP_PORT", value: "abc", wantContain: "HTTP_PORT"},
		{name: "out-of-range HTTP_PORT", key: "HTTP_PORT", value: "70000", wantContain: "HTTP_PORT"},
		{name: "zero METRICS_PORT", key: "METRICS_PORT", value: "0", wantContain: "METRICS_PORT"},
		{name: "bad POSTGRES_DSN scheme", key: "POSTGRES_DSN", value: "mysql://user:pass@127.0.0.1:3306/db", wantContain: "POSTGRES_DSN"},
		{name: "malformed POSTGRES_DSN host", key: "POSTGRES_DSN", value: "postgres:///db", wantContain: "POSTGRES_DSN"},
		{name: "REDIS_ADDR missing port", key: "REDIS_ADDR", value: "127.0.0.1", wantContain: "REDIS_ADDR"},
		{name: "REDIS_ADDR bad port", key: "REDIS_ADDR", value: "127.0.0.1:99999", wantContain: "REDIS_ADDR"},
		{name: "invalid SHUTDOWN_TIMEOUT", key: "SHUTDOWN_TIMEOUT", value: "soon", wantContain: "SHUTDOWN_TIMEOUT"},
		{name: "non-positive SHUTDOWN_TIMEOUT", key: "SHUTDOWN_TIMEOUT", value: "-5s", wantContain: "SHUTDOWN_TIMEOUT"},
		{name: "invalid STALE_DRIVER_TTL", key: "STALE_DRIVER_TTL", value: "0s", wantContain: "STALE_DRIVER_TTL"},
		{name: "invalid RECONCILE_INTERVAL", key: "RECONCILE_INTERVAL", value: "bad", wantContain: "RECONCILE_INTERVAL"},
		{name: "invalid LOCATION_RATE_LIMIT_RPS", key: "LOCATION_RATE_LIMIT_RPS", value: "0", wantContain: "LOCATION_RATE_LIMIT_RPS"},
		{name: "invalid LOCATION_RATE_LIMIT_BURST", key: "LOCATION_RATE_LIMIT_BURST", value: "-1", wantContain: "LOCATION_RATE_LIMIT_BURST"},
		{name: "zero LOCATION_MAX_BATCH", key: "LOCATION_MAX_BATCH", value: "0", wantContain: "LOCATION_MAX_BATCH"},
		{name: "non-numeric LOCATION_MAX_BATCH", key: "LOCATION_MAX_BATCH", value: "abc", wantContain: "LOCATION_MAX_BATCH"},
		{name: "invalid REDIS_OP_TIMEOUT", key: "REDIS_OP_TIMEOUT", value: "bad", wantContain: "REDIS_OP_TIMEOUT"},
		{name: "zero REDIS_OP_TIMEOUT", key: "REDIS_OP_TIMEOUT", value: "0s", wantContain: "REDIS_OP_TIMEOUT"},
		{name: "invalid DB_QUERY_TIMEOUT", key: "DB_QUERY_TIMEOUT", value: "-1ms", wantContain: "DB_QUERY_TIMEOUT"},
		{name: "invalid DB_CONNECT_TIMEOUT", key: "DB_CONNECT_TIMEOUT", value: "0s", wantContain: "DB_CONNECT_TIMEOUT"},
		{name: "invalid POOL_ACQUIRE_TIMEOUT", key: "POOL_ACQUIRE_TIMEOUT", value: "bad", wantContain: "POOL_ACQUIRE_TIMEOUT"},
		{name: "zero POOL_ACQUIRE_TIMEOUT", key: "POOL_ACQUIRE_TIMEOUT", value: "0s", wantContain: "POOL_ACQUIRE_TIMEOUT"},
		{name: "negative POOL_ACQUIRE_TIMEOUT", key: "POOL_ACQUIRE_TIMEOUT", value: "-10ms", wantContain: "POOL_ACQUIRE_TIMEOUT"},
		{name: "invalid MATCH_RADIUS_KM", key: "MATCH_RADIUS_KM", value: "0", wantContain: "MATCH_RADIUS_KM"},
		{name: "non-numeric MATCH_RADIUS_KM", key: "MATCH_RADIUS_KM", value: "abc", wantContain: "MATCH_RADIUS_KM"},
		{name: "invalid MATCH_RADIUS_EXPANDED_KM", key: "MATCH_RADIUS_EXPANDED_KM", value: "-1", wantContain: "MATCH_RADIUS_EXPANDED_KM"},
		{name: "expanded radius smaller than base", key: "MATCH_RADIUS_EXPANDED_KM", value: "3", wantContain: "MATCH_RADIUS_EXPANDED_KM"},
		{name: "invalid MATCH_CANDIDATE_COUNT", key: "MATCH_CANDIDATE_COUNT", value: "0", wantContain: "MATCH_CANDIDATE_COUNT"},
		{name: "invalid OFFER_TTL", key: "OFFER_TTL", value: "bad", wantContain: "OFFER_TTL"},
		{name: "invalid MAX_MATCH_ATTEMPTS", key: "MAX_MATCH_ATTEMPTS", value: "0", wantContain: "MAX_MATCH_ATTEMPTS"},
		{name: "invalid OFFER_REAPER_INTERVAL", key: "OFFER_REAPER_INTERVAL", value: "-1s", wantContain: "OFFER_REAPER_INTERVAL"},
		{name: "invalid MAX_INFLIGHT_MATCHES", key: "MAX_INFLIGHT_MATCHES", value: "0", wantContain: "MAX_INFLIGHT_MATCHES"},
		{name: "invalid IDEMPOTENCY_TTL", key: "IDEMPOTENCY_TTL", value: "0h", wantContain: "IDEMPOTENCY_TTL"},
		{name: "invalid WS_SEND_BUFFER", key: "WS_SEND_BUFFER", value: "0", wantContain: "WS_SEND_BUFFER"},
		{name: "invalid WS_PING_INTERVAL", key: "WS_PING_INTERVAL", value: "bad", wantContain: "WS_PING_INTERVAL"},
		{name: "invalid WS_PONG_TIMEOUT", key: "WS_PONG_TIMEOUT", value: "0s", wantContain: "WS_PONG_TIMEOUT"},
		{name: "invalid WS_TICKET_TTL", key: "WS_TICKET_TTL", value: "-5s", wantContain: "WS_TICKET_TTL"},
		{name: "invalid OUTBOX_BATCH", key: "OUTBOX_BATCH", value: "0", wantContain: "OUTBOX_BATCH"},
		{name: "invalid OUTBOX_POLL_INTERVAL", key: "OUTBOX_POLL_INTERVAL", value: "bad", wantContain: "OUTBOX_POLL_INTERVAL"},
		{name: "invalid LOG_LEVEL", key: "LOG_LEVEL", value: "verbose", wantContain: "LOG_LEVEL"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := baseEnv()
			env[tc.key] = tc.value
			_, err := config.LoadFrom(mapLookup(env))
			if err == nil {
				t.Fatalf("expected error for %s=%q, got nil", tc.key, tc.value)
			}
			if !strings.Contains(err.Error(), tc.wantContain) {
				t.Fatalf("expected error containing %q, got %q", tc.wantContain, err.Error())
			}
		})
	}
}
