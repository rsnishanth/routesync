package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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
	GoVersion     string `json:"go_version"`
	NumCPU        int    `json:"num_cpu"`
	DockerVersion string `json:"docker_version,omitempty"`
	Timestamp     string `json:"timestamp"`
}

type InvariantCounts struct {
	ActiveDriverDoubleBookings int `json:"invariant_1_active_driver_double_bookings"`
	HistoricalOverlaps         int `json:"invariant_2_historical_overlaps"`
	ActiveRiderDoubleBookings  int `json:"invariant_3_active_rider_double_bookings"`
	DriverProjectionMismatch   int `json:"invariant_4_driver_projection_mismatch"`
}

type Result struct {
	Scenario   string           `json:"scenario"`
	Passed     bool             `json:"passed"`
	DurationS  float64          `json:"duration_s"`
	Rig        RigInfo          `json:"rig"`
	Invariants *InvariantCounts `json:"invariants,omitempty"`
	Details    map[string]any   `json:"details,omitempty"`
}

type chaosEnv struct {
	baseURL    string
	metricsURL string
	compose    string
	signer     *auth.HMACSigner
	httpClient *http.Client
	pool       *pgxpool.Pool
	rdb        *goredis.Client
}

func main() {
	scenario := flag.String("scenario", "", "chaos scenario: t5 or t6")
	baseURL := flag.String("base-url", "http://127.0.0.1:8080", "RouteSync HTTP base URL")
	metricsURL := flag.String("metrics-url", "http://127.0.0.1:9090", "RouteSync metrics base URL")
	dsn := flag.String("postgres-dsn", os.Getenv("POSTGRES_DSN"), "PostgreSQL DSN (defaults to $POSTGRES_DSN)")
	redisAddr := flag.String("redis-addr", os.Getenv("REDIS_ADDR"), "Redis address (defaults to $REDIS_ADDR)")
	secret := flag.String("auth-secret", os.Getenv("AUTH_HMAC_SECRET"), "HMAC secret >= 32 bytes (defaults to $AUTH_HMAC_SECRET)")
	composeFile := flag.String("compose-file", filepath.Join("deploy", "docker-compose.yml"), "docker compose file path")
	outPath := flag.String("out", "", "optional JSON result output file")
	flag.Parse()

	if *scenario == "" {
		fatalf("missing -scenario (expected t5 or t6)")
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

	e := &chaosEnv{
		baseURL:    strings.TrimRight(*baseURL, "/"),
		metricsURL: strings.TrimRight(*metricsURL, "/"),
		compose:    *composeFile,
		signer:     signer,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        500,
				MaxIdleConnsPerHost: 500,
			},
		},
		pool: pool,
		rdb:  rdb,
	}

	var res Result
	switch strings.ToLower(*scenario) {
	case "t5":
		res, err = e.runT5(ctx)
	case "t6":
		res, err = e.runT6(ctx)
	default:
		fatalf("unknown scenario %q (expected t5 or t6)", *scenario)
	}
	if err != nil {
		fatalf("scenario %s failed: %v", *scenario, err)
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
		GoVersion: runtime.Version(),
		NumCPU:    runtime.NumCPU(),
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}
	if out, err := exec.Command("docker", "version", "--format", "{{.Server.Version}}").Output(); err == nil {
		rig.DockerVersion = strings.TrimSpace(string(out))
	}
	return rig
}

func (e *chaosEnv) dockerCompose(args ...string) error {
	full := append([]string{"compose", "-f", e.compose}, args...)
	cmd := exec.Command("docker", full...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker %s: %w: %s", strings.Join(full, " "), err, string(out))
	}
	return nil
}

func (e *chaosEnv) resetData(ctx context.Context) error {
	if _, err := e.pool.Exec(ctx, `TRUNCATE TABLE trip_events, idempotency_keys, trips, drivers, riders RESTART IDENTITY CASCADE`); err != nil {
		return err
	}
	return e.rdb.Del(ctx, "drivers:geo", "drivers:seen", "drivers:available", "drivers:on_trip", "drivers:last_ts").Err()
}

func (e *chaosEnv) seed(ctx context.Context, drivers, riders int, prefix string) ([]uuid.UUID, []string, []uuid.UUID, []string, error) {
	dIDs := make([]uuid.UUID, drivers)
	dToks := make([]string, drivers)
	dRows := make([][]any, drivers)
	for i := 0; i < drivers; i++ {
		id := uuid.New()
		dIDs[i] = id
		tok, err := e.signer.Sign(id.String(), auth.RoleDriver)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		dToks[i] = tok
		dRows[i] = []any{id, fmt.Sprintf("Driver %s %d", prefix, i), fmt.Sprintf("%s-%05d", prefix, i), "AVAILABLE"}
	}
	if _, err := e.pool.CopyFrom(ctx, pgx.Identifier{"drivers"}, []string{"id", "full_name", "vehicle_plate", "availability_status"}, pgx.CopyFromRows(dRows)); err != nil {
		return nil, nil, nil, nil, err
	}
	nowMs := float64(time.Now().UTC().UnixMilli())
	pipe := e.rdb.Pipeline()
	for _, id := range dIDs {
		pipe.SAdd(ctx, "drivers:available", id.String())
		pipe.ZAdd(ctx, "drivers:seen", goredis.Z{Score: nowMs, Member: id.String()})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, nil, nil, nil, err
	}

	rIDs := make([]uuid.UUID, riders)
	rToks := make([]string, riders)
	rRows := make([][]any, riders)
	for i := 0; i < riders; i++ {
		id := uuid.New()
		rIDs[i] = id
		tok, err := e.signer.Sign(id.String(), auth.RoleRider)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		rToks[i] = tok
		rRows[i] = []any{id, fmt.Sprintf("Rider %s %d", prefix, i), fmt.Sprintf("%s-%05d@example.com", prefix, i)}
	}
	if _, err := e.pool.CopyFrom(ctx, pgx.Identifier{"riders"}, []string{"id", "full_name", "email"}, pgx.CopyFromRows(rRows)); err != nil {
		return nil, nil, nil, nil, err
	}
	return dIDs, dToks, rIDs, rToks, nil
}

func (e *chaosEnv) putLocation(ctx context.Context, token string, lat, lng float64) (int, error) {
	body, _ := json.Marshal([]map[string]any{{"lat": lat, "lng": lng, "ts": time.Now().UTC().Format(time.RFC3339Nano)}})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, e.baseURL+"/v1/drivers/location", bytes.NewReader(body))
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

func (e *chaosEnv) createTrip(ctx context.Context, token string, lat, lng float64) (int, []byte, error) {
	body, _ := json.Marshal(map[string]float64{"pickup_lat": lat, "pickup_lng": lng})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+"/v1/trips", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	data, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, data, nil
}

func (e *chaosEnv) waitReady(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, e.baseURL+"/readyz", nil)
		resp, err := e.httpClient.Do(req)
		cancel()
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return true
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	return false
}

func (e *chaosEnv) scrapeCounterSum(ctx context.Context, prefix string) (float64, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, e.metricsURL+"/metrics", nil)
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return 0, err
	}
	var sum float64
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		if strings.HasPrefix(line, prefix) {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
				if err == nil {
					sum += v
				}
			}
		}
	}
	return sum, nil
}

func (e *chaosEnv) checkInvariants(ctx context.Context) (InvariantCounts, error) {
	var inv InvariantCounts
	if err := e.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT driver_id FROM trips
			WHERE driver_id IS NOT NULL AND status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')
			GROUP BY driver_id HAVING COUNT(*) > 1
		) s`).Scan(&inv.ActiveDriverDoubleBookings); err != nil {
		return inv, err
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			WITH driver_trips AS (
				SELECT id, driver_id, matched_at,
				       LAG(COALESCE(completed_at, cancelled_at)) OVER (PARTITION BY driver_id ORDER BY matched_at, id) AS prev_ended_at
				FROM trips WHERE driver_id IS NOT NULL AND matched_at IS NOT NULL
			)
			SELECT 1 FROM driver_trips WHERE prev_ended_at IS NOT NULL AND matched_at < prev_ended_at
		) s`).Scan(&inv.HistoricalOverlaps); err != nil {
		return inv, err
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT rider_id FROM trips
			WHERE status IN ('REQUESTED', 'MATCHED', 'ACCEPTED', 'IN_PROGRESS')
			GROUP BY rider_id HAVING COUNT(*) > 1
		) s`).Scan(&inv.ActiveRiderDoubleBookings); err != nil {
		return inv, err
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM drivers d
		FULL OUTER JOIN trips t
		  ON t.driver_id = d.id AND t.status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')
		WHERE (d.availability_status = 'ON_TRIP' AND (t.id IS NULL OR d.active_trip_id IS DISTINCT FROM t.id))
		   OR (t.id IS NOT NULL AND (d.availability_status IS DISTINCT FROM 'ON_TRIP' OR d.active_trip_id IS DISTINCT FROM t.id))
	`).Scan(&inv.DriverProjectionMismatch); err != nil {
		return inv, err
	}
	return inv, nil
}

// T5: stop redis mid-load -> confirm 503s -> start redis -> DEL routesync:epoch -> confirm rebuild & ON_TRIP guard survival.
func (e *chaosEnv) runT5(ctx context.Context) (Result, error) {
	start := time.Now()
	if err := e.resetData(ctx); err != nil {
		return Result{}, err
	}
	const (
		numDrivers = 60
		numRiders  = 60
		onTripCnt  = 20
	)
	dIDs, dToks, _, rToks, err := e.seed(ctx, numDrivers, numRiders, "T5")
	if err != nil {
		return Result{}, err
	}
	for i := 0; i < numDrivers; i++ {
		if _, err := e.putLocation(ctx, dToks[i], baseLat, baseLng); err != nil {
			return Result{}, fmt.Errorf("prime driver %d: %w", i, err)
		}
	}

	// Put 20 drivers ON_TRIP via real POST /v1/trips.
	onTripDrivers := make([]string, 0, onTripCnt)
	for i := 0; i < onTripCnt; i++ {
		code, body, cerr := e.createTrip(ctx, rToks[i], baseLat, baseLng)
		if cerr != nil || code != http.StatusCreated {
			return Result{}, fmt.Errorf("seed ON_TRIP %d: status=%d err=%v", i, code, cerr)
		}
		var tr struct {
			DriverID string `json:"driver_id"`
		}
		_ = json.Unmarshal(body, &tr)
		if tr.DriverID != "" {
			onTripDrivers = append(onTripDrivers, tr.DriverID)
		}
	}

	rebuildsBefore, _ := e.scrapeCounterSum(ctx, "routesync_epoch_rebuilds_total")

	// Step A: stop Redis mid-load and verify 503s.
	if err := e.dockerCompose("stop", "redis"); err != nil {
		return Result{}, err
	}
	var outageLoc503, outageMatch503 int
	for i := 0; i < 5; i++ {
		if code, cerr := e.putLocation(ctx, dToks[onTripCnt+i], baseLat, baseLng); cerr == nil && code == http.StatusServiceUnavailable {
			outageLoc503++
		}
		if code, _, cerr := e.createTrip(ctx, rToks[onTripCnt+i], baseLat, baseLng); cerr == nil && code == http.StatusServiceUnavailable {
			outageMatch503++
		}
	}

	// Step B: start Redis and confirm recovery.
	if err := e.dockerCompose("start", "redis"); err != nil {
		return Result{}, err
	}
	recovered := e.waitReady(30 * time.Second)

	// Step C: DEL routesync:epoch (since AOF preserves it across restart) and trigger rebuild.
	epochDeleted := e.rdb.Del(ctx, "routesync:epoch").Err() == nil
	postDelLocCode, _ := e.putLocation(ctx, dToks[numDrivers-1], baseLat, baseLng)

	// Verify ON_TRIP drivers were re-hydrated into drivers:on_trip and do NOT enter drivers:geo on fresh ping.
	onTripSetCount := 0
	onTripLeakedGeo := 0
	for _, did := range onTripDrivers {
		if isMember, _ := e.rdb.SIsMember(ctx, "drivers:on_trip", did).Result(); isMember {
			onTripSetCount++
		}
		// Find token for this ON_TRIP driver and send a fresh location ping.
		for idx, id := range dIDs {
			if id.String() == did {
				_, _ = e.putLocation(ctx, dToks[idx], baseLat, baseLng)
				break
			}
		}
		if pos, _ := e.rdb.GeoPos(ctx, "drivers:geo", did).Result(); len(pos) > 0 && pos[0] != nil {
			onTripLeakedGeo++
		}
	}

	rebuildsAfter, _ := e.scrapeCounterSum(ctx, "routesync_epoch_rebuilds_total")
	rebuildDelta := rebuildsAfter - rebuildsBefore

	// Confirm matching works again after rebuild + fresh ping.
	postRebuildMatchCode, _, _ := e.createTrip(ctx, rToks[numRiders-1], baseLat, baseLng)

	inv, err := e.checkInvariants(ctx)
	if err != nil {
		return Result{}, err
	}
	invOK := inv.ActiveDriverDoubleBookings == 0 && inv.ActiveRiderDoubleBookings == 0 && inv.DriverProjectionMismatch == 0
	passed := (outageLoc503 > 0 || outageMatch503 > 0) &&
		recovered &&
		epochDeleted &&
		rebuildDelta >= 1 &&
		onTripSetCount == len(onTripDrivers) &&
		onTripLeakedGeo == 0 &&
		postDelLocCode == http.StatusAccepted &&
		invOK

	return Result{
		Scenario:   "T5",
		Passed:     passed,
		DurationS:  math.Round(time.Since(start).Seconds()*100) / 100,
		Invariants: &inv,
		Details: map[string]any{
			"outage_loc_503":            outageLoc503,
			"outage_match_503":          outageMatch503,
			"recovered_readyz_200":      recovered,
			"epoch_deleted":             epochDeleted,
			"epoch_rebuilds_before":     rebuildsBefore,
			"epoch_rebuilds_after":      rebuildsAfter,
			"epoch_rebuilds_delta":      rebuildDelta,
			"on_trip_seeded":            len(onTripDrivers),
			"on_trip_hydrated_in_redis": onTripSetCount,
			"on_trip_leaked_into_geo":   onTripLeakedGeo,
			"post_del_location_status":  postDelLocCode,
			"post_rebuild_match_status": postRebuildMatchCode,
		},
	}, nil
}

// T6: pause Postgres during a concurrent claim burst, unpause, confirm recovery & 0 inconsistent driver rows.
func (e *chaosEnv) runT6(ctx context.Context) (Result, error) {
	start := time.Now()
	if err := e.resetData(ctx); err != nil {
		return Result{}, err
	}
	const count = 200
	_, dToks, _, rToks, err := e.seed(ctx, count, count, "T6")
	if err != nil {
		return Result{}, err
	}
	for i := 0; i < count; i++ {
		if _, err := e.putLocation(ctx, dToks[i], baseLat, baseLng); err != nil {
			return Result{}, fmt.Errorf("prime driver %d: %w", i, err)
		}
	}

	poolTimeoutsBefore, _ := e.scrapeCounterSum(ctx, "routesync_db_pool_acquire_timeouts_total")

	var (
		mu       sync.Mutex
		statuses = make(map[string]int)
		wg       sync.WaitGroup
		netErrs  atomic.Int64
	)
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			code, _, cerr := e.createTrip(ctx, rToks[idx], baseLat, baseLng)
			if cerr != nil {
				netErrs.Add(1)
				return
			}
			mu.Lock()
			statuses[strconv.Itoa(code)]++
			mu.Unlock()
		}(i)
	}

	time.Sleep(5 * time.Millisecond)
	pauseErr := e.dockerCompose("pause", "postgres")
	time.Sleep(3 * time.Second)
	unpauseErr := e.dockerCompose("unpause", "postgres")
	wg.Wait()

	if pauseErr != nil {
		return Result{}, pauseErr
	}
	if unpauseErr != nil {
		return Result{}, unpauseErr
	}

	recovered := e.waitReady(30 * time.Second)
	poolTimeoutsAfter, _ := e.scrapeCounterSum(ctx, "routesync_db_pool_acquire_timeouts_total")

	inv, err := e.checkInvariants(ctx)
	if err != nil {
		return Result{}, err
	}
	invOK := inv.ActiveDriverDoubleBookings == 0 && inv.ActiveRiderDoubleBookings == 0 && inv.DriverProjectionMismatch == 0

	return Result{
		Scenario:   "T6",
		Passed:     recovered && invOK,
		DurationS:  math.Round(time.Since(start).Seconds()*100) / 100,
		Invariants: &inv,
		Details: map[string]any{
			"burst_size":               count,
			"statuses":                 statuses,
			"network_errors":           netErrs.Load(),
			"recovered_readyz_200":     recovered,
			"pool_timeouts_before":     poolTimeoutsBefore,
			"pool_timeouts_after":      poolTimeoutsAfter,
			"pool_timeouts_delta":      poolTimeoutsAfter - poolTimeoutsBefore,
			"inconsistent_driver_rows": inv.DriverProjectionMismatch,
		},
	}, nil
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "chaos: "+format+"\n", args...)
	os.Exit(1)
}
