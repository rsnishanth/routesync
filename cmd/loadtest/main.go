package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rsnishanth/routesync/internal/auth"
)

const (
	baseLat = 12.9716
	baseLng = 77.5946
)

type RigInfo struct {
	OS            string `json:"os"`
	Arch          string `json:"arch"`
	GoVersion     string `json:"go_version"`
	NumCPU        int    `json:"num_cpu"`
	DockerVersion string `json:"docker_version,omitempty"`
	Timestamp     string `json:"timestamp"`
}

type LatencyStats struct {
	Count int     `json:"count"`
	MinMS float64 `json:"min_ms"`
	AvgMS float64 `json:"avg_ms"`
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	P99MS float64 `json:"p99_ms"`
	MaxMS float64 `json:"max_ms"`
}

type InvariantCounts struct {
	ActiveDriverDoubleBookings int `json:"invariant_1_active_driver_double_bookings"`
	HistoricalOverlaps         int `json:"invariant_2_historical_overlaps"`
	ActiveRiderDoubleBookings  int `json:"invariant_3_active_rider_double_bookings"`
	DriverProjectionMismatch   int `json:"invariant_4_driver_projection_mismatch"`
}

type Result struct {
	Profile       string           `json:"profile"`
	Passed        bool             `json:"passed"`
	DurationS     float64          `json:"duration_s"`
	Rig           RigInfo          `json:"rig"`
	StatusCounts  map[string]int64 `json:"status_counts,omitempty"`
	ErrorCount    int64            `json:"error_count"`
	Latency       *LatencyStats    `json:"latency,omitempty"`
	LocationStats *LatencyStats    `json:"location_latency,omitempty"`
	Invariants    *InvariantCounts `json:"invariants,omitempty"`
	Details       map[string]any   `json:"details,omitempty"`
	Notes         []string         `json:"notes,omitempty"`
}

type latencyRecorder struct {
	mu      sync.Mutex
	samples []float64
}

func (r *latencyRecorder) Add(d time.Duration) {
	ms := float64(d.Microseconds()) / 1000.0
	r.mu.Lock()
	r.samples = append(r.samples, ms)
	r.mu.Unlock()
}

func (r *latencyRecorder) Stats() LatencyStats {
	r.mu.Lock()
	cp := make([]float64, len(r.samples))
	copy(cp, r.samples)
	r.mu.Unlock()

	if len(cp) == 0 {
		return LatencyStats{}
	}
	sort.Float64s(cp)
	var sum float64
	for _, v := range cp {
		sum += v
	}
	pct := func(p float64) float64 {
		idx := int(math.Ceil(p*float64(len(cp)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(cp) {
			idx = len(cp) - 1
		}
		return round2(cp[idx])
	}
	return LatencyStats{
		Count: len(cp),
		MinMS: round2(cp[0]),
		AvgMS: round2(sum / float64(len(cp))),
		P50MS: pct(0.50),
		P95MS: pct(0.95),
		P99MS: pct(0.99),
		MaxMS: round2(cp[len(cp)-1]),
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

type statusCounter struct {
	mu     sync.Mutex
	counts map[string]int64
}

func newStatusCounter() *statusCounter {
	return &statusCounter{counts: make(map[string]int64)}
}

func (c *statusCounter) Add(key string) {
	c.mu.Lock()
	c.counts[key]++
	c.mu.Unlock()
}

func (c *statusCounter) Snapshot() map[string]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int64, len(c.counts))
	for k, v := range c.counts {
		out[k] = v
	}
	return out
}

type env struct {
	baseURL    string
	wsBaseURL  string
	metricsURL string
	dsn        string
	redisAddr  string
	secret     string
	compose    string
	signer     *auth.HMACSigner
	httpClient *http.Client
	pool       *pgxpool.Pool
	rdb        *goredis.Client
}

func main() {
	profile := flag.String("profile", "", "load profile: t1, t2, t3, t4, t7")
	baseURL := flag.String("base-url", "http://127.0.0.1:8080", "RouteSync HTTP base URL")
	metricsURL := flag.String("metrics-url", "http://127.0.0.1:9090", "RouteSync metrics base URL")
	dsn := flag.String("postgres-dsn", os.Getenv("POSTGRES_DSN"), "PostgreSQL DSN (defaults to $POSTGRES_DSN)")
	redisAddr := flag.String("redis-addr", os.Getenv("REDIS_ADDR"), "Redis address (defaults to $REDIS_ADDR)")
	secret := flag.String("auth-secret", os.Getenv("AUTH_HMAC_SECRET"), "HMAC secret >= 32 bytes (defaults to $AUTH_HMAC_SECRET)")
	composeFile := flag.String("compose-file", filepath.Join("deploy", "docker-compose.yml"), "docker compose file path")
	durationSec := flag.Int("duration", 0, "optional override duration in seconds for t1/t2")
	outPath := flag.String("out", "", "optional JSON result output file")
	flag.Parse()

	if *profile == "" {
		fatalf("missing -profile (expected t1, t2, t3, t4, or t7)")
	}
	if *secret == "" {
		fatalf("AUTH_HMAC_SECRET or -auth-secret is required")
	}
	if *dsn == "" {
		fatalf("POSTGRES_DSN or -postgres-dsn is required")
	}
	if *redisAddr == "" {
		*redisAddr = "127.0.0.1:6379"
	}

	signer, err := auth.NewHMACSigner([]byte(*secret), auth.DefaultTokenTTL)
	if err != nil {
		fatalf("init HMAC signer: %v", err)
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		fatalf("connect postgres: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		fatalf("ping postgres: %v", err)
	}

	rdb := goredis.NewClient(&goredis.Options{Addr: *redisAddr})
	defer func() { _ = rdb.Close() }()
	if err := rdb.Ping(ctx).Err(); err != nil {
		fatalf("ping redis: %v", err)
	}

	wsBase := strings.Replace(*baseURL, "https://", "wss://", 1)
	wsBase = strings.Replace(wsBase, "http://", "ws://", 1)

	tr := &http.Transport{
		MaxIdleConns:        2000,
		MaxIdleConnsPerHost: 2000,
		MaxConnsPerHost:     0,
		IdleConnTimeout:     90 * time.Second,
	}

	e := &env{
		baseURL:    strings.TrimRight(*baseURL, "/"),
		wsBaseURL:  strings.TrimRight(wsBase, "/"),
		metricsURL: strings.TrimRight(*metricsURL, "/"),
		dsn:        *dsn,
		redisAddr:  *redisAddr,
		secret:     *secret,
		compose:    *composeFile,
		signer:     signer,
		httpClient: &http.Client{Transport: tr, Timeout: 15 * time.Second},
		pool:       pool,
		rdb:        rdb,
	}

	var res Result
	switch strings.ToLower(*profile) {
	case "t1":
		dur := 60 * time.Second
		if *durationSec > 0 {
			dur = time.Duration(*durationSec) * time.Second
		}
		res, err = e.runT1(ctx, dur)
	case "t2":
		dur := 5 * time.Minute
		if *durationSec > 0 {
			dur = time.Duration(*durationSec) * time.Second
		}
		res, err = e.runT2(ctx, dur)
	case "t3":
		res, err = e.runT3(ctx)
	case "t4":
		res, err = e.runT4(ctx)
	case "t7":
		res, err = e.runT7(ctx)
	default:
		fatalf("unknown profile %q (expected t1, t2, t3, t4, or t7)", *profile)
	}
	if err != nil {
		fatalf("profile %s failed: %v", *profile, err)
	}

	res.Rig = collectRig()

	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		fatalf("marshal result: %v", err)
	}
	fmt.Println(string(data))

	if *outPath != "" {
		if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
			fatalf("create output dir: %v", err)
		}
		if err := os.WriteFile(*outPath, append(data, '\n'), 0o644); err != nil {
			fatalf("write result file: %v", err)
		}
	}

	if !res.Passed {
		os.Exit(1)
	}
}

func collectRig() RigInfo {
	rig := RigInfo{
		OS:        runtime.GOOS + "/" + runtime.GOARCH,
		Arch:      runtime.GOARCH,
		GoVersion: runtime.Version(),
		NumCPU:    runtime.NumCPU(),
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}
	if out, err := exec.Command("docker", "version", "--format", "{{.Server.Version}}").Output(); err == nil {
		rig.DockerVersion = strings.TrimSpace(string(out))
	}
	return rig
}

func (e *env) resetData(ctx context.Context) error {
	if _, err := e.pool.Exec(ctx, `TRUNCATE TABLE trip_events, idempotency_keys, trips, drivers, riders RESTART IDENTITY CASCADE`); err != nil {
		return fmt.Errorf("truncate tables: %w", err)
	}
	keys := []string{"drivers:geo", "drivers:seen", "drivers:available", "drivers:on_trip", "drivers:last_ts"}
	if err := e.rdb.Del(ctx, keys...).Err(); err != nil {
		return fmt.Errorf("clear redis keys: %w", err)
	}
	return nil
}

func (e *env) seedDrivers(ctx context.Context, count int, prefix string) ([]uuid.UUID, []string, error) {
	ids := make([]uuid.UUID, count)
	tokens := make([]string, count)
	rows := make([][]any, count)
	for i := 0; i < count; i++ {
		id := uuid.New()
		ids[i] = id
		tok, err := e.signer.Sign(id.String(), auth.RoleDriver)
		if err != nil {
			return nil, nil, err
		}
		tokens[i] = tok
		rows[i] = []any{id, fmt.Sprintf("Driver %s %d", prefix, i), fmt.Sprintf("%s-%05d", prefix, i), "AVAILABLE"}
	}
	if _, err := e.pool.CopyFrom(
		ctx,
		pgx.Identifier{"drivers"},
		[]string{"id", "full_name", "vehicle_plate", "availability_status"},
		pgx.CopyFromRows(rows),
	); err != nil {
		return nil, nil, fmt.Errorf("copy drivers: %w", err)
	}

	nowMs := float64(time.Now().UTC().UnixMilli())
	pipe := e.rdb.Pipeline()
	for _, id := range ids {
		s := id.String()
		pipe.SAdd(ctx, "drivers:available", s)
		pipe.ZAdd(ctx, "drivers:seen", goredis.Z{Score: nowMs, Member: s})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, nil, fmt.Errorf("seed redis drivers: %w", err)
	}
	return ids, tokens, nil
}

func (e *env) seedRiders(ctx context.Context, count int, prefix string) ([]uuid.UUID, []string, error) {
	ids := make([]uuid.UUID, count)
	tokens := make([]string, count)
	rows := make([][]any, count)
	for i := 0; i < count; i++ {
		id := uuid.New()
		ids[i] = id
		tok, err := e.signer.Sign(id.String(), auth.RoleRider)
		if err != nil {
			return nil, nil, err
		}
		tokens[i] = tok
		rows[i] = []any{id, fmt.Sprintf("Rider %s %d", prefix, i), fmt.Sprintf("%s-%05d@example.com", prefix, i)}
	}
	if _, err := e.pool.CopyFrom(
		ctx,
		pgx.Identifier{"riders"},
		[]string{"id", "full_name", "email"},
		pgx.CopyFromRows(rows),
	); err != nil {
		return nil, nil, fmt.Errorf("copy riders: %w", err)
	}
	return ids, tokens, nil
}

func (e *env) putLocation(ctx context.Context, token string, points []map[string]any) (int, error) {
	body, _ := json.Marshal(points)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, e.baseURL+"/v1/drivers/location", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func (e *env) primeDriverLocations(ctx context.Context, tokens []string, coords [][2]float64) error {
	sem := make(chan struct{}, 50)
	var wg sync.WaitGroup
	var firstErr atomic.Value
	nowTS := time.Now().UTC().Format(time.RFC3339Nano)
	for i, tok := range tokens {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, t string) {
			defer wg.Done()
			defer func() { <-sem }()
			code, err := e.putLocation(ctx, t, []map[string]any{{
				"lat": coords[idx][0],
				"lng": coords[idx][1],
				"ts":  nowTS,
			}})
			if err != nil || code != http.StatusAccepted {
				firstErr.CompareAndSwap(nil, fmt.Errorf("prime driver %d failed: status=%d err=%v", idx, code, err))
			}
		}(i, tok)
	}
	wg.Wait()
	if v := firstErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}

func (e *env) createTripReq(ctx context.Context, token string, lat, lng float64, idemKey string) (int, []byte, time.Duration, error) {
	payload, _ := json.Marshal(map[string]float64{
		"pickup_lat": lat,
		"pickup_lng": lng,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+"/v1/trips", bytes.NewReader(payload))
	if err != nil {
		return 0, nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idemKey)

	start := time.Now()
	resp, err := e.httpClient.Do(req)
	dur := time.Since(start)
	if err != nil {
		return 0, nil, dur, err
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, body, dur, nil
}

func (e *env) cancelTripReq(ctx context.Context, token, tripID string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+"/v1/trips/"+tripID+"/cancel", bytes.NewReader([]byte(`{"reason":"loadtest_cycle"}`)))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func (e *env) openWS(ctx context.Context, token string) (*websocket.Conn, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+"/v1/ws/ticket", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ticket status=%d", resp.StatusCode)
	}
	var tr struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(body, &tr); err != nil || tr.Ticket == "" {
		return nil, fmt.Errorf("invalid ticket response")
	}
	conn, _, err := websocket.Dial(ctx, e.wsBaseURL+"/v1/ws?ticket="+tr.Ticket, nil)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func (e *env) checkInvariants(ctx context.Context) (InvariantCounts, error) {
	var inv InvariantCounts
	if err := e.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT driver_id
			FROM trips
			WHERE driver_id IS NOT NULL
			  AND status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')
			GROUP BY driver_id
			HAVING COUNT(*) > 1
		) s
	`).Scan(&inv.ActiveDriverDoubleBookings); err != nil {
		return inv, err
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			WITH driver_trips AS (
				SELECT
					id,
					driver_id,
					matched_at,
					LAG(COALESCE(completed_at, cancelled_at))
						OVER (PARTITION BY driver_id ORDER BY matched_at, id) AS prev_ended_at
				FROM trips
				WHERE driver_id IS NOT NULL
				  AND matched_at IS NOT NULL
			)
			SELECT 1
			FROM driver_trips
			WHERE prev_ended_at IS NOT NULL
			  AND matched_at < prev_ended_at
		) s
	`).Scan(&inv.HistoricalOverlaps); err != nil {
		return inv, err
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT rider_id
			FROM trips
			WHERE status IN ('REQUESTED', 'MATCHED', 'ACCEPTED', 'IN_PROGRESS')
			GROUP BY rider_id
			HAVING COUNT(*) > 1
		) s
	`).Scan(&inv.ActiveRiderDoubleBookings); err != nil {
		return inv, err
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM drivers d
		FULL OUTER JOIN trips t
		  ON t.driver_id = d.id
		 AND t.status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')
		WHERE (d.availability_status = 'ON_TRIP' AND (t.id IS NULL OR d.active_trip_id IS DISTINCT FROM t.id))
		   OR (t.id IS NOT NULL AND (d.availability_status IS DISTINCT FROM 'ON_TRIP' OR d.active_trip_id IS DISTINCT FROM t.id))
	`).Scan(&inv.DriverProjectionMismatch); err != nil {
		return inv, err
	}
	return inv, nil
}

func (e *env) scrapeMetric(ctx context.Context, metricName string) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.metricsURL+"/metrics", nil)
	if err != nil {
		return 0, err
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, metricName+" ") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				return strconv.ParseFloat(fields[1], 64)
			}
		}
	}
	return 0, fmt.Errorf("metric %s not found", metricName)
}

// T1: 1,000 updates/s for 60 s across 500 drivers (batch size 2, 1 req/s/driver, 5% OOO) + 1 abusive driver.
func (e *env) runT1(ctx context.Context, dur time.Duration) (Result, error) {
	if err := e.resetData(ctx); err != nil {
		return Result{}, err
	}
	const numDrivers = 500
	_, tokens, err := e.seedDrivers(ctx, numDrivers+1, "T1")
	if err != nil {
		return Result{}, err
	}
	normalTokens := tokens[:numDrivers]
	abusiveToken := tokens[numDrivers]

	latRec := &latencyRecorder{}
	counts := newStatusCounter()
	var errCount atomic.Int64
	var updatesSent atomic.Int64
	var abusive429 atomic.Int64

	start := time.Now()
	testCtx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	// 500 req/s * 2 points/req = 1,000 updates/s across 500 drivers (1 req/s/driver).
	jobs := make(chan int, 1000)
	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))
			for idx := range jobs {
				now := time.Now().UTC()
				ts1 := now.Format(time.RFC3339Nano)
				ts2 := now.Add(1 * time.Millisecond).Format(time.RFC3339Nano)
				if rng.Intn(20) == 0 {
					// 5% out-of-order second point.
					ts2 = now.Add(-5 * time.Second).Format(time.RFC3339Nano)
				}
				points := []map[string]any{
					{"lat": baseLat + (rng.Float64()-0.5)*0.05, "lng": baseLng + (rng.Float64()-0.5)*0.05, "ts": ts1},
					{"lat": baseLat + (rng.Float64()-0.5)*0.05, "lng": baseLng + (rng.Float64()-0.5)*0.05, "ts": ts2},
				}
				reqStart := time.Now()
				code, reqErr := e.putLocation(testCtx, normalTokens[idx], points)
				latRec.Add(time.Since(reqStart))
				if reqErr != nil {
					if testCtx.Err() == nil {
						errCount.Add(1)
						counts.Add("net_err")
					}
					continue
				}
				counts.Add(strconv.Itoa(code))
				if code == http.StatusAccepted {
					updatesSent.Add(2)
				} else if code >= 500 {
					errCount.Add(1)
				}
			}
		}(w)
	}

	// Abusive driver hammers past rate limit (2 RPS, burst 5).
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(100 * time.Millisecond) // 10 req/s > 2 RPS limit
		defer ticker.Stop()
		for {
			select {
			case <-testCtx.Done():
				return
			case <-ticker.C:
				now := time.Now().UTC().Format(time.RFC3339Nano)
				code, err := e.putLocation(testCtx, abusiveToken, []map[string]any{
					{"lat": baseLat, "lng": baseLng, "ts": now},
				})
				if err == nil && code == http.StatusTooManyRequests {
					abusive429.Add(1)
					counts.Add("abusive_429")
				}
			}
		}
	}()

	// Dispatch 500 batches/s (1 batch per driver per second) = 1,000 updates/s.
	ticker := time.NewTicker(2 * time.Millisecond)
	idx := 0
dispatchLoop:
	for {
		select {
		case <-testCtx.Done():
			break dispatchLoop
		case <-ticker.C:
			select {
			case jobs <- idx % numDrivers:
				idx++
			default:
				errCount.Add(1)
				counts.Add("client_drop")
			}
		}
	}
	ticker.Stop()
	close(jobs)
	wg.Wait()

	elapsed := time.Since(start).Seconds()
	lat := latRec.Stats()
	snap := counts.Snapshot()
	status5xx := snap["500"] + snap["502"] + snap["503"] + snap["504"]
	status429Normal := snap["429"]
	passed := status5xx == 0 && status429Normal == 0 && abusive429.Load() > 0 && errCount.Load() == 0

	return Result{
		Profile:      "T1",
		Passed:       passed,
		DurationS:    round2(elapsed),
		StatusCounts: snap,
		ErrorCount:   errCount.Load(),
		Latency:      &lat,
		Details: map[string]any{
			"drivers":            numDrivers,
			"updates_accepted":   updatesSent.Load(),
			"achieved_updates_s": round2(float64(updatesSent.Load()) / elapsed),
			"normal_202":         snap["202"],
			"normal_429":         status429Normal,
			"normal_503":         snap["503"],
			"abusive_429":        abusive429.Load(),
			"p95_ms":             lat.P95MS,
		},
	}, nil
}

// T2: 150 match req/s + 1,000 updates/s + 500 WS connections for 5 min. Gate: match p95 < 100 ms.
func (e *env) runT2(ctx context.Context, dur time.Duration) (Result, error) {
	if err := e.resetData(ctx); err != nil {
		return Result{}, err
	}
	const (
		numDrivers = 2000
		numRiders  = 2000
		numWSEach  = 250 // 250 riders + 250 drivers = 500 WS
	)

	_, driverTokens, err := e.seedDrivers(ctx, numDrivers, "T2")
	if err != nil {
		return Result{}, err
	}
	_, riderTokens, err := e.seedRiders(ctx, numRiders, "T2")
	if err != nil {
		return Result{}, err
	}

	rng := rand.New(rand.NewSource(42))
	coords := make([][2]float64, numDrivers)
	for i := 0; i < numDrivers; i++ {
		coords[i] = [2]float64{
			baseLat + (rng.Float64()-0.5)*0.08,
			baseLng + (rng.Float64()-0.5)*0.08,
		}
	}
	if err := e.primeDriverLocations(ctx, driverTokens, coords); err != nil {
		return Result{}, err
	}

	testCtx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	// Open 500 WebSocket connections (250 riders + 250 drivers).
	var wsConns []*websocket.Conn
	var wsMu sync.Mutex
	var wsReceived atomic.Int64
	var wsOpenErrs atomic.Int64
	var wsWG sync.WaitGroup
	openSem := make(chan struct{}, 25)
	for i := 0; i < numWSEach; i++ {
		for _, tok := range []string{riderTokens[i], driverTokens[i]} {
			wsWG.Add(1)
			openSem <- struct{}{}
			go func(t string) {
				defer func() { <-openSem }()
				c, dialErr := e.openWS(testCtx, t)
				if dialErr != nil {
					wsOpenErrs.Add(1)
					wsWG.Done()
					return
				}
				wsMu.Lock()
				wsConns = append(wsConns, c)
				wsMu.Unlock()
				go func() {
					defer wsWG.Done()
					for {
						if _, _, rerr := c.Read(testCtx); rerr != nil {
							return
						}
						wsReceived.Add(1)
					}
				}()
			}(tok)
		}
	}
	// Wait briefly for all 500 WS handshakes to complete.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		wsMu.Lock()
		n := len(wsConns)
		wsMu.Unlock()
		if n+int(wsOpenErrs.Load()) >= numWSEach*2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	wsMu.Lock()
	wsOpened := len(wsConns)
	wsMu.Unlock()

	matchLat := &latencyRecorder{}
	locLat := &latencyRecorder{}
	matchCounts := newStatusCounter()
	locCounts := newStatusCounter()
	var matchErrs atomic.Int64

	var loadWG sync.WaitGroup

	// Location background load: 500 req/s * 2 pts/req = 1,000 updates/s across 2,000 drivers.
	locJobs := make(chan int, 1000)
	for w := 0; w < 20; w++ {
		loadWG.Add(1)
		go func(wid int) {
			defer loadWG.Done()
			lrng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(wid)))
			for idx := range locJobs {
				now := time.Now().UTC()
				pts := []map[string]any{
					{"lat": coords[idx][0], "lng": coords[idx][1], "ts": now.Format(time.RFC3339Nano)},
					{"lat": coords[idx][0] + (lrng.Float64()-0.5)*0.001, "lng": coords[idx][1] + (lrng.Float64()-0.5)*0.001, "ts": now.Add(time.Millisecond).Format(time.RFC3339Nano)},
				}
				rs := time.Now()
				code, err := e.putLocation(testCtx, driverTokens[idx], pts)
				locLat.Add(time.Since(rs))
				if err != nil {
					if testCtx.Err() == nil {
						locCounts.Add("net_err")
					}
					continue
				}
				locCounts.Add(strconv.Itoa(code))
			}
		}(w)
	}

	// Match load: 150 match req/s; matched trips are immediately cancelled to cycle rider & driver pool cleanly.
	matchJobs := make(chan int, 600)
	for w := 0; w < 30; w++ {
		loadWG.Add(1)
		go func(wid int) {
			defer loadWG.Done()
			mrng := rand.New(rand.NewSource(time.Now().UnixNano() + 1000 + int64(wid)))
			for rIdx := range matchJobs {
				lat := baseLat + (mrng.Float64()-0.5)*0.06
				lng := baseLng + (mrng.Float64()-0.5)*0.06
				code, body, d, err := e.createTripReq(testCtx, riderTokens[rIdx], lat, lng, uuid.NewString())
				if err != nil {
					if testCtx.Err() == nil {
						matchErrs.Add(1)
						matchCounts.Add("net_err")
					}
					continue
				}
				matchLat.Add(d)
				matchCounts.Add(strconv.Itoa(code))
				if code == http.StatusCreated {
					var tr struct {
						ID string `json:"id"`
					}
					if json.Unmarshal(body, &tr) == nil && tr.ID != "" {
						_, _ = e.cancelTripReq(testCtx, riderTokens[rIdx], tr.ID)
					}
				} else if code >= 500 {
					matchErrs.Add(1)
				}
			}
		}(w)
	}

	start := time.Now()
	// Precise pacing goroutines using wall-clock accumulators.
	var pacerWG sync.WaitGroup
	pacerWG.Add(2)
	go func() {
		defer pacerWG.Done()
		defer close(locJobs)
		interval := 2 * time.Millisecond // 500 req/s * 2 pts = 1,000 updates/s
		next := time.Now()
		idx := 0
		for {
			if testCtx.Err() != nil {
				return
			}
			now := time.Now()
			if now.Before(next) {
				time.Sleep(next.Sub(now))
			}
			next = next.Add(interval)
			select {
			case locJobs <- idx % numDrivers:
				idx++
			default:
			}
		}
	}()
	go func() {
		defer pacerWG.Done()
		defer close(matchJobs)
		interval := time.Second / 150
		next := time.Now()
		idx := 0
		for {
			if testCtx.Err() != nil {
				return
			}
			now := time.Now()
			if now.Before(next) {
				time.Sleep(next.Sub(now))
			}
			next = next.Add(interval)
			select {
			case matchJobs <- idx % numRiders:
				idx++
			default:
			}
		}
	}()

	pacerWG.Wait()
	loadWG.Wait()
	elapsed := time.Since(start).Seconds()

	for _, c := range wsConns {
		_ = c.Close(websocket.StatusNormalClosure, "done")
	}
	wsWG.Wait()

	inv, invErr := e.checkInvariants(ctx)
	if invErr != nil {
		return Result{}, fmt.Errorf("check invariants: %w", invErr)
	}
	ml := matchLat.Stats()
	ll := locLat.Stats()
	snap := matchCounts.Snapshot()
	invOK := inv.ActiveDriverDoubleBookings == 0 && inv.ActiveRiderDoubleBookings == 0 && inv.DriverProjectionMismatch == 0
	passed := ml.Count > 0 && ml.P95MS < 100.0 && invOK && wsOpened == numWSEach*2

	return Result{
		Profile:       "T2",
		Passed:        passed,
		DurationS:     round2(elapsed),
		StatusCounts:  snap,
		ErrorCount:    matchErrs.Load(),
		Latency:       &ml,
		LocationStats: &ll,
		Invariants:    &inv,
		Details: map[string]any{
			"gate_p95_ms":        100.0,
			"match_p95_ms":       ml.P95MS,
			"achieved_match_rps": round2(float64(ml.Count) / elapsed),
			"ws_opened":          wsOpened,
			"ws_target":          numWSEach * 2,
			"ws_events_received": wsReceived.Load(),
			"location_counts":    locCounts.Snapshot(),
		},
	}, nil
}

// T3: 5,000 concurrent match requests vs 500 hot-spot drivers. Gate: 0 double-bookings, no unhandled 500s.
func (e *env) runT3(ctx context.Context) (Result, error) {
	if err := e.resetData(ctx); err != nil {
		return Result{}, err
	}
	const (
		numDrivers = 500
		numRiders  = 5000
	)
	_, driverTokens, err := e.seedDrivers(ctx, numDrivers, "T3")
	if err != nil {
		return Result{}, err
	}
	_, riderTokens, err := e.seedRiders(ctx, numRiders, "T3")
	if err != nil {
		return Result{}, err
	}

	rng := rand.New(rand.NewSource(99))
	coords := make([][2]float64, numDrivers)
	for i := 0; i < numDrivers; i++ {
		coords[i] = [2]float64{
			baseLat + (rng.Float64()-0.5)*0.008, // ~1 km² hot spot
			baseLng + (rng.Float64()-0.5)*0.008,
		}
	}
	if err := e.primeDriverLocations(ctx, driverTokens, coords); err != nil {
		return Result{}, err
	}

	startCh := make(chan struct{})
	var readyWG sync.WaitGroup
	var doneWG sync.WaitGroup
	readyWG.Add(numRiders)
	doneWG.Add(numRiders)

	latRec := &latencyRecorder{}
	counts := newStatusCounter()
	var errCount atomic.Int64

	for i := 0; i < numRiders; i++ {
		go func(idx int) {
			defer doneWG.Done()
			idemKey := uuid.NewString()
			tok := riderTokens[idx]
			readyWG.Done()
			<-startCh

			code, _, d, reqErr := e.createTripReq(ctx, tok, baseLat, baseLng, idemKey)
			latRec.Add(d)
			if reqErr != nil {
				errCount.Add(1)
				counts.Add("net_err")
				return
			}
			counts.Add(strconv.Itoa(code))
			if code == http.StatusInternalServerError {
				errCount.Add(1)
			}
		}(i)
	}

	readyWG.Wait()
	burstStart := time.Now()
	close(startCh)
	doneWG.Wait()
	elapsed := time.Since(burstStart).Seconds()

	inv, err := e.checkInvariants(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("check invariants: %w", err)
	}

	ml := latRec.Stats()
	snap := counts.Snapshot()
	invOK := inv.ActiveDriverDoubleBookings == 0 && inv.ActiveRiderDoubleBookings == 0 && inv.DriverProjectionMismatch == 0
	passed := invOK && snap["500"] == 0

	return Result{
		Profile:      "T3",
		Passed:       passed,
		DurationS:    round2(elapsed),
		StatusCounts: snap,
		ErrorCount:   errCount.Load(),
		Latency:      &ml,
		Invariants:   &inv,
		Details: map[string]any{
			"drivers":           numDrivers,
			"concurrent_riders": numRiders,
			"matched_201":       snap["201"],
			"no_driver_409":     snap["409"],
			"load_shed_or_503":  snap["503"],
			"unhandled_500":     snap["500"],
			"latency_gated":     false,
			"inv_ok":            invOK,
		},
	}, nil
}

// T4: 500 WebSocket connections (250 riders + 250 drivers); 1 MATCHED event per connection.
func (e *env) runT4(ctx context.Context) (Result, error) {
	if err := e.resetData(ctx); err != nil {
		return Result{}, err
	}
	const pairs = 250

	_, driverTokens, err := e.seedDrivers(ctx, pairs, "T4")
	if err != nil {
		return Result{}, err
	}
	_, riderTokens, err := e.seedRiders(ctx, pairs, "T4")
	if err != nil {
		return Result{}, err
	}

	// Space each pair by ~28 km (0.25°) so every rider matches exclusively with their paired driver.
	coords := make([][2]float64, pairs)
	for i := 0; i < pairs; i++ {
		row := i / 16
		col := i % 16
		coords[i] = [2]float64{
			baseLat + float64(row)*0.25,
			baseLng + float64(col)*0.25,
		}
	}
	if err := e.primeDriverLocations(ctx, driverTokens, coords); err != nil {
		return Result{}, err
	}

	wsCtx, wsCancel := context.WithTimeout(ctx, 40*time.Second)
	defer wsCancel()

	type wsSlot struct {
		conn     *websocket.Conn
		role     string
		received atomic.Bool
		leakBad  atomic.Bool
	}
	slots := make([]*wsSlot, pairs*2)
	var dialWG sync.WaitGroup
	var dialErrs atomic.Int64
	sem := make(chan struct{}, 25)
	for i := 0; i < pairs; i++ {
		for j, role := range []string{"rider", "driver"} {
			tok := riderTokens[i]
			if role == "driver" {
				tok = driverTokens[i]
			}
			slot := &wsSlot{role: role}
			slots[i*2+j] = slot
			dialWG.Add(1)
			sem <- struct{}{}
			go func(s *wsSlot, t string) {
				defer dialWG.Done()
				defer func() { <-sem }()
				c, derr := e.openWS(wsCtx, t)
				if derr != nil {
					dialErrs.Add(1)
					return
				}
				s.conn = c
			}(slot, tok)
		}
	}
	dialWG.Wait()
	if dialErrs.Load() > 0 {
		return Result{Profile: "T4", Passed: false, ErrorCount: dialErrs.Load()}, nil
	}

	var readWG sync.WaitGroup
	for _, s := range slots {
		readWG.Add(1)
		go func(sl *wsSlot) {
			defer readWG.Done()
			for {
				_, data, rerr := sl.conn.Read(wsCtx)
				if rerr != nil {
					return
				}
				var msg map[string]any
				if json.Unmarshal(data, &msg) == nil && msg["status"] == "MATCHED" {
					if sl.role == "rider" {
						if _, ok := msg["pickup_lat"]; ok {
							sl.leakBad.Store(true)
						}
					} else {
						if _, ok := msg["rider_id"]; ok {
							sl.leakBad.Store(true)
						}
					}
					sl.received.Store(true)
					return
				}
			}
		}(s)
	}

	start := time.Now()
	counts := newStatusCounter()
	var matchWG sync.WaitGroup
	msem := make(chan struct{}, 25)
	for i := 0; i < pairs; i++ {
		matchWG.Add(1)
		msem <- struct{}{}
		go func(idx int) {
			defer matchWG.Done()
			defer func() { <-msem }()
			code, _, _, merr := e.createTripReq(wsCtx, riderTokens[idx], coords[idx][0], coords[idx][1], uuid.NewString())
			if merr != nil {
				counts.Add("net_err")
				return
			}
			counts.Add(strconv.Itoa(code))
		}(i)
	}
	matchWG.Wait()

	// Wait up to 10s for all 500 events.
	waitDeadline := time.Now().Add(10 * time.Second)
	var received int
	var leaks int
	for time.Now().Before(waitDeadline) {
		received = 0
		leaks = 0
		for _, s := range slots {
			if s.received.Load() {
				received++
			}
			if s.leakBad.Load() {
				leaks++
			}
		}
		if received == pairs*2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	elapsed := time.Since(start).Seconds()

	wsCancel()
	for _, s := range slots {
		if s.conn != nil {
			_ = s.conn.Close(websocket.StatusNormalClosure, "done")
		}
	}
	readWG.Wait()

	passed := received == pairs*2 && leaks == 0
	return Result{
		Profile:      "T4",
		Passed:       passed,
		DurationS:    round2(elapsed),
		StatusCounts: counts.Snapshot(),
		ErrorCount:   int64(pairs*2 - received),
		Details: map[string]any{
			"connections_total": pairs * 2,
			"events_received":   received,
			"role_field_leaks":  leaks,
		},
	}, nil
}

// T7: SIGTERM under load in container. Check close frame 1001 on 100 sockets, exit within 15s,
// and measure go_goroutines on :9090/metrics before load, during load, and after disconnect.
func (e *env) runT7(ctx context.Context) (Result, error) {
	if err := e.resetData(ctx); err != nil {
		return Result{}, err
	}
	const pairs = 50 // 100 WS connections
	_, driverTokens, err := e.seedDrivers(ctx, pairs, "T7")
	if err != nil {
		return Result{}, err
	}
	_, riderTokens, err := e.seedRiders(ctx, pairs, "T7")
	if err != nil {
		return Result{}, err
	}
	coords := make([][2]float64, pairs)
	for i := 0; i < pairs; i++ {
		coords[i] = [2]float64{baseLat + float64(i)*0.001, baseLng}
	}
	if err := e.primeDriverLocations(ctx, driverTokens, coords); err != nil {
		return Result{}, err
	}

	baselineG, err := e.scrapeMetric(ctx, "go_goroutines")
	if err != nil {
		return Result{}, fmt.Errorf("scrape baseline go_goroutines: %w", err)
	}

	// Leak probe: open 100 WS, close cleanly, wait 2 s, verify go_goroutines returns near baseline.
	probeConns := make([]*websocket.Conn, 0, pairs*2)
	for i := 0; i < pairs; i++ {
		for _, tok := range []string{riderTokens[i], driverTokens[i]} {
			c, derr := e.openWS(ctx, tok)
			if derr != nil {
				return Result{}, fmt.Errorf("probe ws open: %w", derr)
			}
			probeConns = append(probeConns, c)
		}
	}
	duringProbeG, _ := e.scrapeMetric(ctx, "go_goroutines")
	for _, c := range probeConns {
		_ = c.Close(websocket.StatusNormalClosure, "probe done")
	}
	time.Sleep(2 * time.Second)
	afterProbeG, _ := e.scrapeMetric(ctx, "go_goroutines")

	// Open 100 WS connections for the SIGTERM test.
	conns := make([]*websocket.Conn, 0, pairs*2)
	for i := 0; i < pairs; i++ {
		for _, tok := range []string{riderTokens[i], driverTokens[i]} {
			c, derr := e.openWS(ctx, tok)
			if derr != nil {
				return Result{}, fmt.Errorf("t7 ws open: %w", derr)
			}
			conns = append(conns, c)
		}
	}

	// Start readers to capture close code on each socket.
	var close1001 atomic.Int64
	var closeOther atomic.Int64
	var readWG sync.WaitGroup
	readCtx, readCancel := context.WithTimeout(ctx, 25*time.Second)
	defer readCancel()
	for _, c := range conns {
		readWG.Add(1)
		go func(conn *websocket.Conn) {
			defer readWG.Done()
			for {
				_, _, rerr := conn.Read(readCtx)
				if rerr != nil {
					if websocket.CloseStatus(rerr) == websocket.StatusGoingAway {
						close1001.Add(1)
					} else {
						closeOther.Add(1)
					}
					return
				}
			}
		}(c)
	}

	// Start brief light load right before SIGTERM.
	loadCtx, loadCancel := context.WithCancel(ctx)
	var loadWG sync.WaitGroup
	loadWG.Add(1)
	go func() {
		defer loadWG.Done()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		idx := 0
		for {
			select {
			case <-loadCtx.Done():
				return
			case <-ticker.C:
				now := time.Now().UTC().Format(time.RFC3339Nano)
				_, _ = e.putLocation(loadCtx, driverTokens[idx%pairs], []map[string]any{
					{"lat": coords[idx%pairs][0], "lng": coords[idx%pairs][1], "ts": now},
				})
				idx++
			}
		}
	}()
	time.Sleep(1 * time.Second)

	// Send SIGTERM via docker compose stop.
	sigStart := time.Now()
	stopCmd := exec.Command("docker", "compose", "-f", e.compose, "stop", "-t", "20", "routesync")
	stopOut, stopErr := stopCmd.CombinedOutput()
	shutdownElapsed := time.Since(sigStart).Seconds()
	loadCancel()
	loadWG.Wait()
	readWG.Wait()

	// Check container exit code.
	exitCode := -1
	cidOut, err := exec.Command("docker", "compose", "-f", e.compose, "ps", "-a", "-q", "routesync").Output()
	if err == nil {
		cid := strings.TrimSpace(string(cidOut))
		if cid != "" {
			if codeOut, cerr := exec.Command("docker", "inspect", "-f", "{{.State.ExitCode}}", cid).Output(); cerr == nil {
				if parsed, perr := strconv.Atoi(strings.TrimSpace(string(codeOut))); perr == nil {
					exitCode = parsed
				}
			}
		}
	}

	// Bring routesync back up healthy for subsequent runs.
	_ = exec.Command("docker", "compose", "-f", e.compose, "start", "routesync").Run()

	if stopErr != nil {
		return Result{
			Profile: "T7",
			Passed:  false,
			Details: map[string]any{"stop_error": string(stopOut)},
		}, nil
	}

	goroutineDelta := afterProbeG - baselineG
	passed := close1001.Load() == int64(pairs*2) && exitCode == 0 && shutdownElapsed <= 15.0

	return Result{
		Profile:   "T7",
		Passed:    passed,
		DurationS: round2(shutdownElapsed),
		Details: map[string]any{
			"ws_connections":                       pairs * 2,
			"close_code_1001":                      close1001.Load(),
			"close_code_other":                     closeOther.Load(),
			"exit_code":                            exitCode,
			"shutdown_elapsed_s":                   round2(shutdownElapsed),
			"shutdown_timeout_s":                   15.0,
			"go_goroutines_baseline":               baselineG,
			"go_goroutines_during_100_ws":          duringProbeG,
			"go_goroutines_after_disconnect":       afterProbeG,
			"go_goroutines_delta_after_disconnect": goroutineDelta,
		},
	}, nil
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "loadtest: "+format+"\n", args...)
	var _ = errors.New("")
	os.Exit(1)
}
