package location_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/observability"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
	redisplatform "github.com/rsnishanth/routesync/internal/platform/redis"
)

func TestLocationStoreAndReconciler_Integration(t *testing.T) {
	dsn := os.Getenv("ROUTESYNC_TEST_POSTGRES_DSN")
	redisAddr := os.Getenv("ROUTESYNC_TEST_REDIS_ADDR")
	if dsn == "" || redisAddr == "" {
		t.Skip("ROUTESYNC_TEST_POSTGRES_DSN and ROUTESYNC_TEST_REDIS_ADDR must both be set; skipping integration tests")
	}

	ctx := context.Background()
	logger := observability.NewLogger(os.Stdout, 0, "test-instance")

	pgPool, err := postgres.New(ctx, postgres.Config{
		DSN:            dsn,
		ConnectTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pgPool.Close()

	rdb, err := redisplatform.New(ctx, redisplatform.Config{Addr: redisAddr})
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	defer rdb.Close()

	// Clean Redis keys for deterministic test isolation.
	if err := rdb.Del(ctx, location.EpochKey, location.GeoKey, location.SeenKey, location.OnTripGuardKey, location.AvailableGuardKey, location.LastTSKey).Err(); err != nil {
		t.Fatalf("clear redis keys: %v", err)
	}

	driverStore := driver.NewPostgresStore(pgPool, 2*time.Second)

	// Create 4 drivers:
	// 1. activeAvail: AVAILABLE with fresh ping in Redis (and in drivers:available)
	// 2. staleAvail: AVAILABLE with old last_seen_at and missing from drivers:geo
	// 3. onTrip: ON_TRIP with active trip and old last_seen_at
	// 4. offlineDriver: OFFLINE (not in drivers:available); pings must be accepted but NOT appear in GEOPOS
	activeAvail, err := driverStore.Create(ctx, driver.CreateParams{FullName: "Active Avail", VehiclePlate: "LINT-" + uuid.NewString()[:8]})
	if err != nil {
		t.Fatalf("create activeAvail: %v", err)
	}
	staleAvail, err := driverStore.Create(ctx, driver.CreateParams{FullName: "Stale Avail", VehiclePlate: "LINT-" + uuid.NewString()[:8]})
	if err != nil {
		t.Fatalf("create staleAvail: %v", err)
	}
	onTrip, err := driverStore.Create(ctx, driver.CreateParams{FullName: "On Trip", VehiclePlate: "LINT-" + uuid.NewString()[:8]})
	if err != nil {
		t.Fatalf("create onTrip: %v", err)
	}
	offlineDriver, err := driverStore.Create(ctx, driver.CreateParams{FullName: "Offline Driver", VehiclePlate: "LINT-" + uuid.NewString()[:8]})
	if err != nil {
		t.Fatalf("create offlineDriver: %v", err)
	}
	riderID := uuid.New()
	tripID := uuid.New()

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pgPool.Exec(bg, `UPDATE drivers SET active_trip_id = NULL, availability_status = 'OFFLINE' WHERE id = $1`, onTrip.ID)
		_, _ = pgPool.Exec(bg, `DELETE FROM trips WHERE id = $1`, tripID)
		_, _ = pgPool.Exec(bg, `DELETE FROM riders WHERE id = $1`, riderID)
		_, _ = pgPool.Exec(bg, `DELETE FROM drivers WHERE id = ANY($1)`, []uuid.UUID{activeAvail.ID, staleAvail.ID, onTrip.ID, offlineDriver.ID})
		_ = rdb.Del(bg, location.EpochKey, location.GeoKey, location.SeenKey, location.OnTripGuardKey, location.AvailableGuardKey, location.LastTSKey).Err()
	})

	if _, err := driverStore.SetAvailability(ctx, activeAvail.ID, driver.StatusAvailable); err != nil {
		t.Fatalf("set activeAvail AVAILABLE: %v", err)
	}
	if _, err := driverStore.SetAvailability(ctx, staleAvail.ID, driver.StatusAvailable); err != nil {
		t.Fatalf("set staleAvail AVAILABLE: %v", err)
	}
	if _, err := pgPool.Exec(ctx, `UPDATE drivers SET last_seen_at = NOW() - INTERVAL '60 seconds' WHERE id = $1`, staleAvail.ID); err != nil {
		t.Fatalf("backdate staleAvail last_seen_at: %v", err)
	}

	if _, err := pgPool.Exec(ctx, `INSERT INTO riders (id, full_name, email) VALUES ($1, 'Rider', $2)`, riderID, riderID.String()+"@example.test"); err != nil {
		t.Fatalf("insert rider: %v", err)
	}
	tx, err := pgPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO trips (id, rider_id, driver_id, status, pickup_lat, pickup_lon, idempotency_key, matched_at, offer_expires_at)
		VALUES ($1, $2, $3, 'MATCHED', 12.9716, 77.5946, $4, NOW(), NOW() + INTERVAL '30 seconds')
	`, tripID, riderID, onTrip.ID, "idem-"+tripID.String()); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert trip: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE drivers
		SET availability_status = 'ON_TRIP', active_trip_id = $2, last_seen_at = NOW() - INTERVAL '60 seconds'
		WHERE id = $1
	`, onTrip.ID, tripID); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set onTrip driver ON_TRIP: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit tx: %v", err)
	}

	// 1. Cold start initializes routesync:epoch and hydrates ON_TRIP driver into guard set.
	locStore := location.NewRedisStore(rdb, driverStore, logger, 500*time.Millisecond)
	if err := locStore.Initialize(ctx); err != nil {
		t.Fatalf("initialize location store: %v", err)
	}
	if !locStore.Ready() {
		t.Fatal("expected location store Ready() == true")
	}
	initialEpoch := locStore.ExpectedEpoch()
	if initialEpoch == "" {
		t.Fatal("expected non-empty initial epoch")
	}
	isMember, err := rdb.SIsMember(ctx, location.OnTripGuardKey, onTrip.ID.String()).Result()
	if err != nil || !isMember {
		t.Fatalf("expected ON_TRIP driver in %s (err=%v, member=%v)", location.OnTripGuardKey, err, isMember)
	}

	// Sync activeAvail into Redis drivers:available so its pings enter drivers:geo.
	if err := locStore.SyncAvailability(ctx, activeAvail.ID, driver.StatusAvailable); err != nil {
		t.Fatalf("sync activeAvail AVAILABLE: %v", err)
	}

	// 2. Valid 3-point batch returns accepted=3, dropped=0 and populates drivers:geo & drivers:seen.
	baseTS := time.Now().UTC().Truncate(time.Second)
	res, err := locStore.IngestBatch(ctx, activeAvail.ID.String(), []location.Point{
		{Lat: 12.9700, Lng: 77.5900, TS: baseTS},
		{Lat: 12.9710, Lng: 77.5910, TS: baseTS.Add(1 * time.Second)},
		{Lat: 12.9720, Lng: 77.5920, TS: baseTS.Add(2 * time.Second)},
	})
	if err != nil {
		t.Fatalf("ingest valid batch: %v", err)
	}
	if res.Accepted != 3 || res.DroppedOutOfOrder != 0 {
		t.Fatalf("expected accepted=3 dropped=0, got %+v", res)
	}

	// 3. Batch with older timestamp drops 1 and accepts 1.
	res2, err := locStore.IngestBatch(ctx, activeAvail.ID.String(), []location.Point{
		{Lat: 12.9600, Lng: 77.5800, TS: baseTS.Add(1 * time.Second)}, // out of order
		{Lat: 12.9730, Lng: 77.5930, TS: baseTS.Add(3 * time.Second)}, // newer
	})
	if err != nil {
		t.Fatalf("ingest mixed batch: %v", err)
	}
	if res2.Accepted != 1 || res2.DroppedOutOfOrder != 1 {
		t.Fatalf("expected accepted=1 dropped=1, got %+v", res2)
	}

	// 4. ON_TRIP driver ping must NOT enter drivers:geo.
	if _, err := locStore.IngestBatch(ctx, onTrip.ID.String(), []location.Point{
		{Lat: 12.9750, Lng: 77.5950, TS: baseTS},
	}); err != nil {
		t.Fatalf("ingest onTrip ping: %v", err)
	}
	onTripGeo, err := rdb.GeoPos(ctx, location.GeoKey, onTrip.ID.String()).Result()
	if err != nil {
		t.Fatalf("geopos onTrip: %v", err)
	}
	if len(onTripGeo) > 0 && onTripGeo[0] != nil {
		t.Fatalf("ON_TRIP driver must not be added to %s, got %+v", location.GeoKey, onTripGeo[0])
	}

	// 4b. OFFLINE driver ping is counted as accepted and updates drivers:seen/last_ts,
	//     but must NOT appear in GEOPOS drivers:geo.
	offRes, err := locStore.IngestBatch(ctx, offlineDriver.ID.String(), []location.Point{
		{Lat: 12.9780, Lng: 77.5980, TS: baseTS},
	})
	if err != nil {
		t.Fatalf("ingest offlineDriver ping: %v", err)
	}
	if offRes.Accepted != 1 || offRes.DroppedOutOfOrder != 0 {
		t.Fatalf("expected offlineDriver ping accepted=1 dropped=0, got %+v", offRes)
	}
	offGeo, err := rdb.GeoPos(ctx, location.GeoKey, offlineDriver.ID.String()).Result()
	if err != nil {
		t.Fatalf("geopos offlineDriver: %v", err)
	}
	if len(offGeo) > 0 && offGeo[0] != nil {
		t.Fatalf("OFFLINE driver must not be added to %s, got %+v", location.GeoKey, offGeo[0])
	}
	offSeen, err := rdb.ZScore(ctx, location.SeenKey, offlineDriver.ID.String()).Result()
	if err != nil || offSeen <= 0 {
		t.Fatalf("expected offlineDriver heartbeat in %s (err=%v, score=%v)", location.SeenKey, err, offSeen)
	}
	offLastTS, err := rdb.HGet(ctx, location.LastTSKey, offlineDriver.ID.String()).Result()
	if err != nil || offLastTS == "" {
		t.Fatalf("expected offlineDriver last_ts in %s (err=%v, val=%q)", location.LastTSKey, err, offLastTS)
	}

	// 5. SCRIPT FLUSH triggers NOSCRIPT fallback to EVAL seamlessly.
	if err := rdb.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("script flush: %v", err)
	}
	res3, err := locStore.IngestBatch(ctx, activeAvail.ID.String(), []location.Point{
		{Lat: 12.9740, Lng: 77.5940, TS: baseTS.Add(4 * time.Second)},
	})
	if err != nil {
		t.Fatalf("ingest after SCRIPT FLUSH: %v", err)
	}
	if res3.Accepted != 1 || res3.DroppedOutOfOrder != 0 {
		t.Fatalf("expected accepted=1 dropped=0 after SCRIPT FLUSH, got %+v", res3)
	}

	// 6. DEL routesync:epoch and drivers:available triggers rebuild, re-hydrates ON_TRIP and AVAILABLE guard sets, updates epoch, and writes batch.
	if err := rdb.Del(ctx, location.EpochKey, location.AvailableGuardKey).Err(); err != nil {
		t.Fatalf("del epoch and available keys: %v", err)
	}
	res4, err := locStore.IngestBatch(ctx, activeAvail.ID.String(), []location.Point{
		{Lat: 12.9760, Lng: 77.5960, TS: baseTS.Add(5 * time.Second)},
	})
	if err != nil {
		t.Fatalf("ingest after DEL epoch: %v", err)
	}
	if res4.Accepted != 1 || res4.DroppedOutOfOrder != 0 {
		t.Fatalf("expected accepted=1 dropped=0 after epoch rebuild, got %+v", res4)
	}
	rebuiltEpoch := locStore.ExpectedEpoch()
	if rebuiltEpoch == "" || rebuiltEpoch == initialEpoch {
		t.Fatalf("expected new epoch different from %q, got %q", initialEpoch, rebuiltEpoch)
	}
	isMember, err = rdb.SIsMember(ctx, location.OnTripGuardKey, onTrip.ID.String()).Result()
	if err != nil || !isMember {
		t.Fatalf("expected ON_TRIP driver re-hydrated after epoch rebuild (err=%v, member=%v)", err, isMember)
	}
	isAvailMember, err := rdb.SIsMember(ctx, location.AvailableGuardKey, activeAvail.ID.String()).Result()
	if err != nil || !isAvailMember {
		t.Fatalf("expected AVAILABLE driver re-hydrated after epoch rebuild (err=%v, member=%v)", err, isAvailMember)
	}

	// 7. Reconciler marks stale AVAILABLE driver OFFLINE, syncs active driver's last_seen_at,
	//    and leaves ON_TRIP driver completely untouched.
	reconciler := location.NewReconciler(driverStore, locStore, logger, 10*time.Second, 30*time.Second)
	stats, err := reconciler.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("reconcile once: %v", err)
	}
	if stats.MarkedOff < 1 {
		t.Fatalf("expected at least 1 driver marked OFFLINE, got %+v", stats)
	}

	gotStale, err := driverStore.GetByID(ctx, staleAvail.ID)
	if err != nil {
		t.Fatalf("get staleAvail: %v", err)
	}
	if gotStale.AvailabilityStatus != driver.StatusOffline {
		t.Fatalf("expected staleAvail OFFLINE after reconcile, got %s", gotStale.AvailabilityStatus)
	}

	gotActive, err := driverStore.GetByID(ctx, activeAvail.ID)
	if err != nil {
		t.Fatalf("get activeAvail: %v", err)
	}
	if gotActive.AvailabilityStatus != driver.StatusAvailable {
		t.Fatalf("expected activeAvail AVAILABLE after reconcile, got %s", gotActive.AvailabilityStatus)
	}
	if gotActive.LastSeenAt == nil {
		t.Fatalf("expected activeAvail.LastSeenAt to be synced from %s", location.SeenKey)
	}

	gotOnTrip, err := driverStore.GetByID(ctx, onTrip.ID)
	if err != nil {
		t.Fatalf("get onTrip: %v", err)
	}
	if gotOnTrip.AvailabilityStatus != driver.StatusOnTrip {
		t.Fatalf("expected onTrip driver to remain ON_TRIP, got %s", gotOnTrip.AvailabilityStatus)
	}

	// Verify active driver still has a valid geopos and stale driver does not.
	positions, err := rdb.GeoPos(ctx, location.GeoKey, activeAvail.ID.String(), staleAvail.ID.String()).Result()
	if err != nil && err != goredis.Nil {
		t.Fatalf("geopos check: %v", err)
	}
	if positions[0] == nil {
		t.Fatalf("expected activeAvail in %s", location.GeoKey)
	}
	if positions[1] != nil {
		t.Fatalf("expected staleAvail absent from %s", location.GeoKey)
	}
	staleInAvail, err := rdb.SIsMember(ctx, location.AvailableGuardKey, staleAvail.ID.String()).Result()
	if err != nil || staleInAvail {
		t.Fatalf("expected staleAvail absent from %s (err=%v, member=%v)", location.AvailableGuardKey, err, staleInAvail)
	}
}
