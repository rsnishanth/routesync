package trip_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/observability"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
	redisplatform "github.com/rsnishanth/routesync/internal/platform/redis"
	"github.com/rsnishanth/routesync/internal/rider"
	"github.com/rsnishanth/routesync/internal/trip"
)

type testEnv struct {
	pgPool      *pgxpool.Pool
	rdb         *goredis.Client
	driverStore *driver.PostgresStore
	riderStore  *rider.PostgresStore
	locStore    *location.RedisStore
	tripStore   *trip.PostgresStore
	svc         *trip.Service
	driverIDs   []uuid.UUID
	riderIDs    []uuid.UUID
}

func setupTestEnv(t *testing.T, offerTTL, reaperInterval time.Duration) *testEnv {
	t.Helper()
	dsn := os.Getenv("ROUTESYNC_TEST_POSTGRES_DSN")
	redisAddr := os.Getenv("ROUTESYNC_TEST_REDIS_ADDR")
	if dsn == "" || redisAddr == "" {
		t.Skip("ROUTESYNC_TEST_POSTGRES_DSN and ROUTESYNC_TEST_REDIS_ADDR must both be set; skipping integration tests")
	}

	ctx := context.Background()
	logger := observability.NewLogger(os.Stdout, 0, "trip-test")

	pgPool, err := postgres.New(ctx, postgres.Config{DSN: dsn, ConnectTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	rdb, err := redisplatform.New(ctx, redisplatform.Config{Addr: redisAddr})
	if err != nil {
		pgPool.Close()
		t.Fatalf("connect redis: %v", err)
	}

	if err := rdb.Del(ctx, location.EpochKey, location.GeoKey, location.SeenKey, location.OnTripGuardKey, location.AvailableGuardKey, location.LastTSKey).Err(); err != nil {
		t.Fatalf("clear redis: %v", err)
	}

	driverStore := driver.NewPostgresStore(pgPool, 2*time.Second)
	riderStore := rider.NewPostgresStore(pgPool, 2*time.Second)
	locStore := location.NewRedisStore(rdb, driverStore, logger, 500*time.Millisecond)
	if err := locStore.Initialize(ctx); err != nil {
		t.Fatalf("init location store: %v", err)
	}
	tripStore := trip.NewPostgresStore(pgPool, 2*time.Second)
	svc := trip.NewService(tripStore, locStore, logger, trip.Config{
		MatchRadiusKM:         5,
		MatchRadiusExpandedKM: 10,
		MatchCandidateCount:   25,
		StaleDriverTTL:        30 * time.Second,
		OfferTTL:              offerTTL,
		MaxMatchAttempts:      3,
		OfferReaperInterval:   reaperInterval,
		IdempotencyTTL:        24 * time.Hour,
	})

	env := &testEnv{
		pgPool:      pgPool,
		rdb:         rdb,
		driverStore: driverStore,
		riderStore:  riderStore,
		locStore:    locStore,
		tripStore:   tripStore,
		svc:         svc,
	}

	t.Cleanup(func() {
		bg := context.Background()
		if len(env.driverIDs) > 0 {
			_, _ = pgPool.Exec(bg, `UPDATE drivers SET active_trip_id = NULL, availability_status = 'OFFLINE' WHERE id = ANY($1)`, env.driverIDs)
		}
		if len(env.riderIDs) > 0 {
			_, _ = pgPool.Exec(bg, `DELETE FROM trip_events WHERE trip_id IN (SELECT id FROM trips WHERE rider_id = ANY($1))`, env.riderIDs)
			_, _ = pgPool.Exec(bg, `DELETE FROM idempotency_keys WHERE rider_id = ANY($1)`, env.riderIDs)
			_, _ = pgPool.Exec(bg, `DELETE FROM trips WHERE rider_id = ANY($1)`, env.riderIDs)
			_, _ = pgPool.Exec(bg, `DELETE FROM riders WHERE id = ANY($1)`, env.riderIDs)
		}
		if len(env.driverIDs) > 0 {
			_, _ = pgPool.Exec(bg, `DELETE FROM drivers WHERE id = ANY($1)`, env.driverIDs)
		}
		_ = rdb.Del(bg, location.EpochKey, location.GeoKey, location.SeenKey, location.OnTripGuardKey, location.AvailableGuardKey, location.LastTSKey).Err()
		_ = rdb.Close()
		pgPool.Close()
	})
	return env
}

func (e *testEnv) seedAvailableDriver(t *testing.T, lat, lng float64) driver.Driver {
	t.Helper()
	ctx := context.Background()
	d, err := e.driverStore.Create(ctx, driver.CreateParams{
		FullName:     "Driver " + uuid.NewString()[:6],
		VehiclePlate: "TRP-" + uuid.NewString()[:8],
	})
	if err != nil {
		t.Fatalf("create driver: %v", err)
	}
	e.driverIDs = append(e.driverIDs, d.ID)
	d, err = e.driverStore.SetAvailability(ctx, d.ID, driver.StatusAvailable)
	if err != nil {
		t.Fatalf("set driver available: %v", err)
	}
	if err := e.locStore.SyncAvailability(ctx, d.ID, driver.StatusAvailable); err != nil {
		t.Fatalf("sync driver available: %v", err)
	}
	if _, err := e.locStore.IngestBatch(ctx, d.ID.String(), []location.Point{
		{Lat: lat, Lng: lng, TS: time.Now().UTC()},
	}); err != nil {
		t.Fatalf("ingest driver ping: %v", err)
	}
	return d
}

func (e *testEnv) seedRider(t *testing.T) rider.Rider {
	t.Helper()
	r, err := e.riderStore.Create(context.Background(), rider.CreateParams{
		FullName: "Rider " + uuid.NewString()[:6],
		Email:    uuid.NewString() + "@example.test",
	})
	if err != nil {
		t.Fatalf("create rider: %v", err)
	}
	e.riderIDs = append(e.riderIDs, r.ID)
	return r
}

func assertNoDoubleBooking(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	var count int
	err := pool.QueryRow(context.Background(), `
		SELECT COUNT(*) FROM (
			SELECT driver_id
			FROM trips
			WHERE driver_id IS NOT NULL
			  AND status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')
			GROUP BY driver_id
			HAVING COUNT(*) > 1
		) s
	`).Scan(&count)
	if err != nil {
		t.Fatalf("double-booking SQL invariant query failed: %v", err)
	}
	if count != 0 {
		t.Fatalf("invariant violation: found %d drivers with >1 active trip", count)
	}
}

func TestTripConcurrency_50RequestsVs5Drivers(t *testing.T) {
	env := setupTestEnv(t, 30*time.Second, 5*time.Second)

	for i := 0; i < 5; i++ {
		env.seedAvailableDriver(t, 12.9700+float64(i)*0.001, 77.5900+float64(i)*0.001)
	}
	riders := make([]rider.Rider, 50)
	for i := 0; i < 50; i++ {
		riders[i] = env.seedRider(t)
	}

	start := make(chan struct{})
	var (
		wg           sync.WaitGroup
		mu           sync.Mutex
		matched      int
		noDriver     int
		poolTimeouts int
		unexpected   []error
		claimedDrvs  = make(map[uuid.UUID]struct{})
	)
	wg.Add(50)
	for i := 0; i < 50; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			out, err := env.svc.CreateTrip(context.Background(), riders[idx].ID, "conc-"+uuid.NewString(), uuid.NewString(), trip.CreateTripParams{
				PickupLat: 12.9710,
				PickupLng: 77.5910,
			})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil && out.Trip.Status == trip.StatusMatched:
				matched++
				if out.Trip.DriverID != nil {
					if _, dup := claimedDrvs[*out.Trip.DriverID]; dup {
						unexpected = append(unexpected, fmt.Errorf("duplicate driver claim %s", *out.Trip.DriverID))
					}
					claimedDrvs[*out.Trip.DriverID] = struct{}{}
				}
			case errors.Is(err, trip.ErrNoDriverFound):
				noDriver++
			case errors.Is(err, postgres.ErrPoolAcquireTimeout):
				// Under 50 concurrent calls vs 20 pool conns, POOL_ACQUIRE_TIMEOUT=150ms sheds load cleanly.
				poolTimeouts++
			default:
				unexpected = append(unexpected, fmt.Errorf("rider %d err=%v status=%v", idx, err, out.ResponseStatus))
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if len(unexpected) > 0 {
		t.Fatalf("unexpected errors: %v", unexpected)
	}
	if matched != 5 || noDriver+poolTimeouts != 45 {
		t.Fatalf("expected 5 matched and 45 NO_DRIVER_FOUND/POOL_TIMEOUT, got matched=%d noDriver=%d poolTimeouts=%d", matched, noDriver, poolTimeouts)
	}
	assertNoDoubleBooking(t, env.pgPool)
}

func TestTripIdempotency_ReplayAndConflict(t *testing.T) {
	env := setupTestEnv(t, 30*time.Second, 5*time.Second)
	env.seedAvailableDriver(t, 12.9716, 77.5946)
	r := env.seedRider(t)

	key := "idem-" + uuid.NewString()
	params := trip.CreateTripParams{PickupLat: 12.9716, PickupLng: 77.5946}

	out1, err := env.svc.CreateTrip(context.Background(), r.ID, key, uuid.NewString(), params)
	if err != nil {
		t.Fatalf("first create trip failed: %v", err)
	}

	out2, err := env.svc.CreateTrip(context.Background(), r.ID, key, uuid.NewString(), params)
	if err != nil {
		t.Fatalf("replay create trip failed: %v", err)
	}
	if !out2.Replayed || out2.ResponseStatus != 201 {
		t.Fatalf("expected replayed 201, got replayed=%v status=%d", out2.Replayed, out2.ResponseStatus)
	}
	var replayedTrip trip.Trip
	if err := json.Unmarshal(out2.ResponseBody, &replayedTrip); err != nil {
		t.Fatalf("unmarshal replayed body: %v", err)
	}
	if replayedTrip.ID != out1.Trip.ID {
		t.Fatalf("expected same trip ID %s, got %s", out1.Trip.ID, replayedTrip.ID)
	}

	// Different body with same key -> ErrIdempotencyKeyReused (422).
	_, err = env.svc.CreateTrip(context.Background(), r.ID, key, uuid.NewString(), trip.CreateTripParams{
		PickupLat: 12.9999, PickupLng: 77.5946,
	})
	if !errors.Is(err, trip.ErrIdempotencyKeyReused) {
		t.Fatalf("expected ErrIdempotencyKeyReused, got %v", err)
	}
}

func TestTripOfferTimeout_ReaperRematchesNextCandidate(t *testing.T) {
	offerTTL := 1 * time.Second
	reaperInterval := 250 * time.Millisecond
	env := setupTestEnv(t, offerTTL, reaperInterval)

	d1 := env.seedAvailableDriver(t, 12.9716, 77.5946) // closest
	d2 := env.seedAvailableDriver(t, 12.9750, 77.5980) // second candidate
	r := env.seedRider(t)

	out, err := env.svc.CreateTrip(context.Background(), r.ID, "to-"+uuid.NewString(), uuid.NewString(), trip.CreateTripParams{
		PickupLat: 12.9716, PickupLng: 77.5946,
	})
	if err != nil {
		t.Fatalf("create trip: %v", err)
	}
	if out.Trip.DriverID == nil || *out.Trip.DriverID != d1.ID {
		t.Fatalf("expected initial match to d1=%s, got %v", d1.ID, out.Trip.DriverID)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go env.svc.RunReaper(ctx)

	deadline := time.Now().Add(offerTTL + 3*reaperInterval + 1*time.Second)
	var cur trip.Trip
	for time.Now().Before(deadline) {
		cur, err = env.svc.GetByID(context.Background(), out.Trip.ID)
		if err == nil && cur.Status == trip.StatusMatched && cur.DriverID != nil && *cur.DriverID == d2.ID {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if cur.Status != trip.StatusMatched || cur.DriverID == nil || *cur.DriverID != d2.ID {
		t.Fatalf("expected trip to re-match to d2=%s after timeout, got status=%s driver=%v", d2.ID, cur.Status, cur.DriverID)
	}

	gotD1, err := env.driverStore.GetByID(context.Background(), d1.ID)
	if err != nil {
		t.Fatalf("get d1: %v", err)
	}
	if gotD1.AvailabilityStatus != driver.StatusOffline {
		t.Fatalf("expected timed out d1 OFFLINE, got %s", gotD1.AvailabilityStatus)
	}
	assertNoDoubleBooking(t, env.pgPool)
}

func TestTripDecline_ReturnsDriverToAvailableAndExcludesFromRematch(t *testing.T) {
	env := setupTestEnv(t, 30*time.Second, 5*time.Second)
	d1 := env.seedAvailableDriver(t, 12.9716, 77.5946) // only candidate
	r := env.seedRider(t)

	out, err := env.svc.CreateTrip(context.Background(), r.ID, "dec-"+uuid.NewString(), uuid.NewString(), trip.CreateTripParams{
		PickupLat: 12.9716, PickupLng: 77.5946,
	})
	if err != nil {
		t.Fatalf("create trip: %v", err)
	}
	if out.Trip.DriverID == nil || *out.Trip.DriverID != d1.ID {
		t.Fatalf("expected match to d1, got %v", out.Trip.DriverID)
	}

	declined, err, redisErr := env.svc.DeclineOffer(context.Background(), out.Trip.ID, d1.ID)
	if err != nil || redisErr != nil {
		t.Fatalf("decline failed: err=%v redisErr=%v", err, redisErr)
	}
	if declined.Status != trip.StatusNoDriverFound {
		t.Fatalf("expected NO_DRIVER_FOUND after sole driver declined (must be excluded), got %s", declined.Status)
	}

	// Verify d1 is in excluded_driver_ids.
	foundExcluded := false
	for _, id := range declined.ExcludedDriverIDs {
		if id == d1.ID {
			foundExcluded = true
		}
	}
	if !foundExcluded {
		t.Fatalf("expected d1=%s in excluded_driver_ids=%v", d1.ID, declined.ExcludedDriverIDs)
	}

	// Verify d1 returned to AVAILABLE in PG and drivers:available in Redis (not drivers:on_trip).
	gotD1, err := env.driverStore.GetByID(context.Background(), d1.ID)
	if err != nil || gotD1.AvailabilityStatus != driver.StatusAvailable || gotD1.ActiveTripID != nil {
		t.Fatalf("expected d1 AVAILABLE with nil active_trip_id, got %+v err=%v", gotD1, err)
	}
	isAvail, _ := env.rdb.SIsMember(context.Background(), location.AvailableGuardKey, d1.ID.String()).Result()
	isOnTrip, _ := env.rdb.SIsMember(context.Background(), location.OnTripGuardKey, d1.ID.String()).Result()
	if !isAvail || isOnTrip {
		t.Fatalf("expected d1 in drivers:available=%v and not in drivers:on_trip=%v", isAvail, isOnTrip)
	}
}

func TestTripRiderCancelFromMatched_ReleasesDriverAtomically(t *testing.T) {
	env := setupTestEnv(t, 30*time.Second, 5*time.Second)
	d1 := env.seedAvailableDriver(t, 12.9716, 77.5946)
	r := env.seedRider(t)

	out, err := env.svc.CreateTrip(context.Background(), r.ID, "can-"+uuid.NewString(), uuid.NewString(), trip.CreateTripParams{
		PickupLat: 12.9716, PickupLng: 77.5946,
	})
	if err != nil {
		t.Fatalf("create trip: %v", err)
	}

	cancelled, err, redisErr := env.svc.CancelTrip(context.Background(), out.Trip.ID, r.ID, "changed mind")
	if err != nil || redisErr != nil {
		t.Fatalf("cancel failed: err=%v redisErr=%v", err, redisErr)
	}
	if cancelled.Status != trip.StatusCancelled {
		t.Fatalf("expected CANCELLED, got %s", cancelled.Status)
	}

	gotD1, err := env.driverStore.GetByID(context.Background(), d1.ID)
	if err != nil || gotD1.AvailabilityStatus != driver.StatusAvailable || gotD1.ActiveTripID != nil {
		t.Fatalf("expected d1 released to AVAILABLE with nil active_trip_id, got %+v err=%v", gotD1, err)
	}
	isAvail, _ := env.rdb.SIsMember(context.Background(), location.AvailableGuardKey, d1.ID.String()).Result()
	isOnTrip, _ := env.rdb.SIsMember(context.Background(), location.OnTripGuardKey, d1.ID.String()).Result()
	if !isAvail || isOnTrip {
		t.Fatalf("expected d1 in drivers:available=%v and not in drivers:on_trip=%v", isAvail, isOnTrip)
	}
	assertNoDoubleBooking(t, env.pgPool)
}
