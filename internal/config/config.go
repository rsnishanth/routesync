package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultHTTPPort               = 8080
	defaultMetricsPort            = 9090
	defaultShutdownTimeout        = 15 * time.Second
	defaultLogLevel               = slog.LevelInfo
	defaultStaleDriverTTL         = 30 * time.Second
	defaultReconcileInterval      = 10 * time.Second
	defaultLocationRateLimitRPS   = 2
	defaultLocationRateLimitBurst = 5
	defaultLocationMaxBatch       = 50
	defaultRedisOpTimeout         = 50 * time.Millisecond
	defaultDBQueryTimeout         = 500 * time.Millisecond
	defaultDBConnectTimeout       = 5 * time.Second
	defaultPoolAcquireTimeout     = 150 * time.Millisecond
	defaultDBMaxConns             = 20
	defaultDBMinConns             = 0
	defaultMatchRadiusKM          = 5.0
	defaultMatchRadiusExpandedKM  = 10.0
	defaultMatchCandidateCount    = 25
	defaultOfferTTL               = 30 * time.Second
	defaultMaxMatchAttempts       = 3
	defaultOfferReaperInterval    = 5 * time.Second
	defaultMaxInflightMatches     = 200
	defaultIdempotencyTTL         = 24 * time.Hour
	defaultWSSendBuffer           = 64
	defaultWSPingInterval         = 20 * time.Second
	defaultWSPongTimeout          = 30 * time.Second
	defaultWSTicketTTL            = 30 * time.Second
	defaultOutboxBatch            = 100
	defaultOutboxPollInterval     = 200 * time.Millisecond
	minAuthHMACSecretBytes        = 32
)

// Config holds validated runtime configuration loaded from environment variables.
type Config struct {
	HTTPPort               int
	MetricsPort            int
	PostgresDSN            string
	RedisAddr              string
	ShutdownTimeout        time.Duration
	LogLevel               slog.Level
	AuthHMACSecret         string
	AuthHMACSecretPrevious string
	StaleDriverTTL         time.Duration
	ReconcileInterval      time.Duration
	LocationRateLimitRPS   int
	LocationRateLimitBurst int
	LocationMaxBatch       int
	RedisOpTimeout         time.Duration
	DBQueryTimeout         time.Duration
	DBConnectTimeout       time.Duration
	PoolAcquireTimeout     time.Duration
	DBMaxConns             int
	DBMinConns             int
	MatchRadiusKM          float64
	MatchRadiusExpandedKM  float64
	MatchCandidateCount    int
	OfferTTL               time.Duration
	MaxMatchAttempts       int
	OfferReaperInterval    time.Duration
	MaxInflightMatches     int
	IdempotencyTTL         time.Duration
	WSSendBuffer           int
	WSPingInterval         time.Duration
	WSPongTimeout          time.Duration
	WSTicketTTL            time.Duration
	WSAllowedOrigins       []string
	OutboxBatch            int
	OutboxPollInterval     time.Duration
}

// HTTPAddr returns the main API listen address formatted for http.Server.
func (c Config) HTTPAddr() string {
	return fmt.Sprintf(":%d", c.HTTPPort)
}

// MetricsAddr returns the metrics listen address formatted for http.Server.
func (c Config) MetricsAddr() string {
	return fmt.Sprintf(":%d", c.MetricsPort)
}

// Load reads and validates configuration from the process environment.
func Load() (Config, error) {
	return LoadFrom(os.LookupEnv)
}

// LoadFrom reads and validates configuration using the provided lookup function.
func LoadFrom(lookup func(string) (string, bool)) (Config, error) {
	var errs []error

	httpPort, err := parsePort(lookup, "HTTP_PORT", defaultHTTPPort)
	if err != nil {
		errs = append(errs, err)
	}

	metricsPort, err := parsePort(lookup, "METRICS_PORT", defaultMetricsPort)
	if err != nil {
		errs = append(errs, err)
	}

	postgresDSN, err := parsePostgresDSN(lookup, "POSTGRES_DSN")
	if err != nil {
		errs = append(errs, err)
	}

	redisAddr, err := parseRedisAddr(lookup, "REDIS_ADDR")
	if err != nil {
		errs = append(errs, err)
	}

	shutdownTimeout, err := parseDuration(lookup, "SHUTDOWN_TIMEOUT", defaultShutdownTimeout)
	if err != nil {
		errs = append(errs, err)
	}

	logLevel, err := parseLogLevel(lookup, "LOG_LEVEL", defaultLogLevel)
	if err != nil {
		errs = append(errs, err)
	}

	authSecret, err := parseHMACSecret(lookup, "AUTH_HMAC_SECRET", minAuthHMACSecretBytes)
	if err != nil {
		errs = append(errs, err)
	}

	authSecretPrev, err := parseOptionalHMACSecret(lookup, "AUTH_HMAC_SECRET_PREVIOUS", minAuthHMACSecretBytes)
	if err != nil {
		errs = append(errs, err)
	}

	staleDriverTTL, err := parseDuration(lookup, "STALE_DRIVER_TTL", defaultStaleDriverTTL)
	if err != nil {
		errs = append(errs, err)
	}

	reconcileInterval, err := parseDuration(lookup, "RECONCILE_INTERVAL", defaultReconcileInterval)
	if err != nil {
		errs = append(errs, err)
	}

	rateLimitRPS, err := parsePositiveInt(lookup, "LOCATION_RATE_LIMIT_RPS", defaultLocationRateLimitRPS)
	if err != nil {
		errs = append(errs, err)
	}

	rateLimitBurst, err := parsePositiveInt(lookup, "LOCATION_RATE_LIMIT_BURST", defaultLocationRateLimitBurst)
	if err != nil {
		errs = append(errs, err)
	}

	locationMaxBatch, err := parsePositiveInt(lookup, "LOCATION_MAX_BATCH", defaultLocationMaxBatch)
	if err != nil {
		errs = append(errs, err)
	}

	redisOpTimeout, err := parseDuration(lookup, "REDIS_OP_TIMEOUT", defaultRedisOpTimeout)
	if err != nil {
		errs = append(errs, err)
	}

	dbQueryTimeout, err := parseDuration(lookup, "DB_QUERY_TIMEOUT", defaultDBQueryTimeout)
	if err != nil {
		errs = append(errs, err)
	}

	dbConnectTimeout, err := parseDuration(lookup, "DB_CONNECT_TIMEOUT", defaultDBConnectTimeout)
	if err != nil {
		errs = append(errs, err)
	}

	poolAcquireTimeout, err := parseDuration(lookup, "POOL_ACQUIRE_TIMEOUT", defaultPoolAcquireTimeout)
	if err != nil {
		errs = append(errs, err)
	}

	dbMaxConns, err := parsePositiveInt(lookup, "DB_MAX_CONNS", defaultDBMaxConns)
	if err != nil {
		errs = append(errs, err)
	}

	dbMinConns, err := parseNonNegativeInt(lookup, "DB_MIN_CONNS", defaultDBMinConns)
	if err != nil {
		errs = append(errs, err)
	}

	matchRadiusKM, err := parsePositiveFloat(lookup, "MATCH_RADIUS_KM", defaultMatchRadiusKM)
	if err != nil {
		errs = append(errs, err)
	}

	matchRadiusExpandedKM, err := parsePositiveFloat(lookup, "MATCH_RADIUS_EXPANDED_KM", defaultMatchRadiusExpandedKM)
	if err != nil {
		errs = append(errs, err)
	}

	matchCandidateCount, err := parsePositiveInt(lookup, "MATCH_CANDIDATE_COUNT", defaultMatchCandidateCount)
	if err != nil {
		errs = append(errs, err)
	}

	offerTTL, err := parseDuration(lookup, "OFFER_TTL", defaultOfferTTL)
	if err != nil {
		errs = append(errs, err)
	}

	maxMatchAttempts, err := parsePositiveInt(lookup, "MAX_MATCH_ATTEMPTS", defaultMaxMatchAttempts)
	if err != nil {
		errs = append(errs, err)
	}

	offerReaperInterval, err := parseDuration(lookup, "OFFER_REAPER_INTERVAL", defaultOfferReaperInterval)
	if err != nil {
		errs = append(errs, err)
	}

	maxInflightMatches, err := parsePositiveInt(lookup, "MAX_INFLIGHT_MATCHES", defaultMaxInflightMatches)
	if err != nil {
		errs = append(errs, err)
	}

	idempotencyTTL, err := parseDuration(lookup, "IDEMPOTENCY_TTL", defaultIdempotencyTTL)
	if err != nil {
		errs = append(errs, err)
	}

	wsSendBuffer, err := parsePositiveInt(lookup, "WS_SEND_BUFFER", defaultWSSendBuffer)
	if err != nil {
		errs = append(errs, err)
	}

	wsPingInterval, err := parseDuration(lookup, "WS_PING_INTERVAL", defaultWSPingInterval)
	if err != nil {
		errs = append(errs, err)
	}

	wsPongTimeout, err := parseDuration(lookup, "WS_PONG_TIMEOUT", defaultWSPongTimeout)
	if err != nil {
		errs = append(errs, err)
	}

	wsTicketTTL, err := parseDuration(lookup, "WS_TICKET_TTL", defaultWSTicketTTL)
	if err != nil {
		errs = append(errs, err)
	}

	wsAllowedOrigins := parseCSV(lookup, "WS_ALLOWED_ORIGINS")

	outboxBatch, err := parsePositiveInt(lookup, "OUTBOX_BATCH", defaultOutboxBatch)
	if err != nil {
		errs = append(errs, err)
	}

	outboxPollInterval, err := parseDuration(lookup, "OUTBOX_POLL_INTERVAL", defaultOutboxPollInterval)
	if err != nil {
		errs = append(errs, err)
	}

	if matchRadiusKM > 0 && matchRadiusExpandedKM > 0 && matchRadiusExpandedKM < matchRadiusKM {
		errs = append(errs, fmt.Errorf("MATCH_RADIUS_EXPANDED_KM (%v) must be >= MATCH_RADIUS_KM (%v)", matchRadiusExpandedKM, matchRadiusKM))
	}
	if dbMaxConns > 0 && dbMinConns > dbMaxConns {
		errs = append(errs, fmt.Errorf("DB_MIN_CONNS (%d) must be <= DB_MAX_CONNS (%d)", dbMinConns, dbMaxConns))
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}

	return Config{
		HTTPPort:               httpPort,
		MetricsPort:            metricsPort,
		PostgresDSN:            postgresDSN,
		RedisAddr:              redisAddr,
		ShutdownTimeout:        shutdownTimeout,
		LogLevel:               logLevel,
		AuthHMACSecret:         authSecret,
		AuthHMACSecretPrevious: authSecretPrev,
		StaleDriverTTL:         staleDriverTTL,
		ReconcileInterval:      reconcileInterval,
		LocationRateLimitRPS:   rateLimitRPS,
		LocationRateLimitBurst: rateLimitBurst,
		LocationMaxBatch:       locationMaxBatch,
		RedisOpTimeout:         redisOpTimeout,
		DBQueryTimeout:         dbQueryTimeout,
		DBConnectTimeout:       dbConnectTimeout,
		PoolAcquireTimeout:     poolAcquireTimeout,
		DBMaxConns:             dbMaxConns,
		DBMinConns:             dbMinConns,
		MatchRadiusKM:          matchRadiusKM,
		MatchRadiusExpandedKM:  matchRadiusExpandedKM,
		MatchCandidateCount:    matchCandidateCount,
		OfferTTL:               offerTTL,
		MaxMatchAttempts:       maxMatchAttempts,
		OfferReaperInterval:    offerReaperInterval,
		MaxInflightMatches:     maxInflightMatches,
		IdempotencyTTL:         idempotencyTTL,
		WSSendBuffer:           wsSendBuffer,
		WSPingInterval:         wsPingInterval,
		WSPongTimeout:          wsPongTimeout,
		WSTicketTTL:            wsTicketTTL,
		WSAllowedOrigins:       wsAllowedOrigins,
		OutboxBatch:            outboxBatch,
		OutboxPollInterval:     outboxPollInterval,
	}, nil
}

func parsePort(lookup func(string) (string, bool), key string, fallback int) (int, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	port, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("%s must be an integer between 1 and 65535, got %q", key, raw)
	}
	return port, nil
}

func parsePositiveInt(lookup func(string) (string, bool), key string, fallback int) (int, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	val, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || val < 1 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, raw)
	}
	return val, nil
}

func parseNonNegativeInt(lookup func(string) (string, bool), key string, fallback int) (int, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	val, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || val < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer, got %q", key, raw)
	}
	return val, nil
}

func parsePositiveFloat(lookup func(string) (string, bool), key string, fallback float64) (float64, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	val, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || val <= 0 {
		return 0, fmt.Errorf("%s must be a positive number, got %q", key, raw)
	}
	return val, nil
}

func parsePostgresDSN(lookup func(string) (string, bool), key string) (string, error) {
	raw, ok := lookup(key)
	val := strings.TrimSpace(raw)
	if !ok || val == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	u, err := url.Parse(val)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" {
		return "", fmt.Errorf("%s must be a valid postgres:// or postgresql:// URL", key)
	}
	return val, nil
}

func parseRedisAddr(lookup func(string) (string, bool), key string) (string, error) {
	raw, ok := lookup(key)
	val := strings.TrimSpace(raw)
	if !ok || val == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	host, portStr, err := net.SplitHostPort(val)
	if err != nil || host == "" {
		return "", fmt.Errorf("%s must be in host:port format, got %q", key, raw)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return "", fmt.Errorf("%s port must be an integer between 1 and 65535, got %q", key, raw)
	}
	return val, nil
}

func parseDuration(lookup func(string) (string, bool), key string, fallback time.Duration) (time.Duration, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration (e.g. 15s), got %q", key, raw)
	}
	return d, nil
}

func parseLogLevel(lookup func(string) (string, bool), key string, fallback slog.Level) (slog.Level, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("%s must be one of debug, info, warn, error, got %q", key, raw)
	}
}

func parseHMACSecret(lookup func(string) (string, bool), key string, minBytes int) (string, error) {
	raw, ok := lookup(key)
	if !ok || raw == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	if len(raw) < minBytes {
		return "", fmt.Errorf("%s must be at least %d bytes", key, minBytes)
	}
	return raw, nil
}

func parseOptionalHMACSecret(lookup func(string) (string, bool), key string, minBytes int) (string, error) {
	raw, ok := lookup(key)
	if !ok || raw == "" {
		return "", nil
	}
	if len(raw) < minBytes {
		return "", fmt.Errorf("%s must be at least %d bytes when set", key, minBytes)
	}
	return raw, nil
}

func parseCSV(lookup func(string) (string, bool), key string) []string {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
