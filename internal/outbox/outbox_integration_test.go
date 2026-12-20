package outbox_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/observability"
	"github.com/rsnishanth/routesync/internal/outbox"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
	"github.com/rsnishanth/routesync/internal/rider"
	"github.com/rsnishanth/routesync/internal/trip"
	"github.com/rsnishanth/routesync/internal/ws"
)

func TestOutboxDispatcher_Integration(t *testing.T) {
	dsn := os.Getenv("ROUTESYNC_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ROUTESYNC_TEST_POSTGRES_DSN not set; skipping outbox integration tests")
	}

	ctx := context.Background()
	pgPool, err := postgres.New(ctx, postgres.Config{DSN: dsn, ConnectTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pgPool.Close()

	logger := observability.NewLogger(io.Discard, 0, "outbox-int")
	riderStore := rider.NewPostgresStore(pgPool, 2*time.Second)
	driverStore := driver.NewPostgresStore(pgPool, 2*time.Second)
	tripStore := trip.NewPostgresStore(pgPool, 2*time.Second)
	outboxStore := outbox.NewPostgresStore(pgPool, 2*time.Second)

	r, err := riderStore.Create(ctx, rider.CreateParams{FullName: "Outbox Rider", Email: uuid.NewString() + "@example.test"})
	if err != nil {
		t.Fatalf("create rider: %v", err)
	}
	d, err := driverStore.Create(ctx, driver.CreateParams{FullName: "Outbox Driver", VehiclePlate: "OBX-" + uuid.NewString()[:8]})
	if err != nil {
		t.Fatalf("create driver: %v", err)
	}
	tripID := uuid.New()
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pgPool.Exec(bg, `UPDATE drivers SET active_trip_id = NULL, availability_status = 'OFFLINE' WHERE id = $1`, d.ID)
		_, _ = pgPool.Exec(bg, `DELETE FROM trip_events WHERE trip_id = $1`, tripID)
		_, _ = pgPool.Exec(bg, `DELETE FROM trips WHERE id = $1`, tripID)
		_, _ = pgPool.Exec(bg, `DELETE FROM riders WHERE id = $1`, r.ID)
		_, _ = pgPool.Exec(bg, `DELETE FROM drivers WHERE id = $1`, d.ID)
	})

	// Insert a MATCHED trip + driver assignment.
	tx, err := pgPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO trips (id, rider_id, driver_id, status, pickup_lat, pickup_lon, pickup_distance_m, idempotency_key, match_attempts, matched_at, offer_expires_at)
		VALUES ($1, $2, $3, 'MATCHED', 12.9716, 77.5946, 250, $4, 1, NOW(), NOW() + INTERVAL '30 seconds')
	`, tripID, r.ID, d.ID, "obx-"+tripID.String()); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert trip: %v", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE drivers SET availability_status = 'ON_TRIP', active_trip_id = $2 WHERE id = $1`, d.ID, tripID); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("update driver: %v", err)
	}
	var eventID1 int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO trip_events (trip_id, trip_version, from_status, to_status, actor_type, payload)
		VALUES ($1, 1, 'REQUESTED', 'MATCHED', 'SYSTEM', $2::jsonb)
		RETURNING id
	`, tripID, `{"driver_id":"`+d.ID.String()+`"}`).Scan(&eventID1); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert trip_event 1: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit tx: %v", err)
	}

	hub := ws.NewHub(logger, ws.ClientConfig{
		SendBuffer:   16,
		PingInterval: 10 * time.Second,
		PongTimeout:  10 * time.Second,
	})
	dispatcher := outbox.NewDispatcher(outboxStore, hub, logger, 100, 50*time.Millisecond)

	mux := http.NewServeMux()
	mux.HandleFunc("/rider", func(w http.ResponseWriter, req *http.Request) {
		conn, err := websocket.Accept(w, req, nil)
		if err != nil {
			return
		}
		hub.Serve(context.Background(), ws.UserKey{Role: auth.RoleRider, ID: r.ID}, conn)
	})
	mux.HandleFunc("/driver", func(w http.ResponseWriter, req *http.Request) {
		conn, err := websocket.Accept(w, req, nil)
		if err != nil {
			return
		}
		hub.Serve(context.Background(), ws.UserKey{Role: auth.RoleDriver, ID: d.ID}, conn)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Connected rider receives trip.event and dispatched_at is set.
	riderConn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/rider", nil)
	if err != nil {
		t.Fatalf("dial rider: %v", err)
	}
	deadline := time.Now().Add(1 * time.Second)
	for hub.ConnectionCount() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := dispatcher.DispatchOnce(ctx); err != nil {
		t.Fatalf("dispatch once: %v", err)
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	_, raw, err := riderConn.Read(rctx)
	cancel()
	if err != nil {
		t.Fatalf("rider read: %v", err)
	}
	var gotRider outbox.RiderEvent
	if err := json.Unmarshal(raw, &gotRider); err != nil {
		t.Fatalf("unmarshal rider event: %v (%s)", err, raw)
	}
	if gotRider.Type != "trip.event" || gotRider.TripID != tripID || gotRider.Status != "MATCHED" {
		t.Fatalf("unexpected rider event: %+v", gotRider)
	}

	var dispatched *time.Time
	if err := pgPool.QueryRow(ctx, `SELECT dispatched_at FROM trip_events WHERE id = $1`, eventID1).Scan(&dispatched); err != nil || dispatched == nil {
		t.Fatalf("expected event %d dispatched_at set, got %v (err=%v)", eventID1, dispatched, err)
	}

	// 2. Offline recipient: disconnect rider, insert v2 ACCEPTED, dispatch -> marked dispatched (Option C)
	//    and on reconnect GetActiveForRider returns current state.
	_ = riderConn.Close(websocket.StatusNormalClosure, "")
	deadline = time.Now().Add(1 * time.Second)
	for hub.ConnectionCount() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := pgPool.Exec(ctx, `UPDATE trips SET status = 'ACCEPTED', offer_expires_at = NULL, version = 2 WHERE id = $1`, tripID); err != nil {
		t.Fatalf("update trip ACCEPTED: %v", err)
	}
	var eventID2 int64
	if err := pgPool.QueryRow(ctx, `
		INSERT INTO trip_events (trip_id, trip_version, from_status, to_status, actor_type, payload)
		VALUES ($1, 2, 'MATCHED', 'ACCEPTED', 'DRIVER', '{}'::jsonb)
		RETURNING id
	`, tripID).Scan(&eventID2); err != nil {
		t.Fatalf("insert trip_event 2: %v", err)
	}
	if _, err := dispatcher.DispatchOnce(ctx); err != nil {
		t.Fatalf("dispatch offline event: %v", err)
	}
	dispatched = nil
	if err := pgPool.QueryRow(ctx, `SELECT dispatched_at FROM trip_events WHERE id = $1`, eventID2).Scan(&dispatched); err != nil || dispatched == nil {
		t.Fatalf("expected offline event %d marked dispatched (Option C), got %v (err=%v)", eventID2, dispatched, err)
	}
	active, err := tripStore.GetActiveForRider(ctx, r.ID)
	if err != nil || active.Status != trip.StatusAccepted {
		t.Fatalf("expected resync GetActiveForRider ACCEPTED, got %+v (err=%v)", active, err)
	}

	// 3. Recipient fallback: clear trips.driver_id and insert decline/timeout/cancel events carrying
	//    payload.declined_driver_id, timed_out_driver_id, released_driver_id -> driver socket receives all 3.
	if _, err := pgPool.Exec(ctx, `UPDATE trips SET status = 'REQUESTED', driver_id = NULL, version = 3 WHERE id = $1`, tripID); err != nil {
		t.Fatalf("clear driver_id on trip: %v", err)
	}
	driverConn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/driver", nil)
	if err != nil {
		t.Fatalf("dial driver: %v", err)
	}
	defer driverConn.Close(websocket.StatusNormalClosure, "")
	deadline = time.Now().Add(1 * time.Second)
	for hub.ConnectionCount() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	fallbacks := []struct {
		ver     int
		toStat  string
		payload string
	}{
		{3, "REQUESTED", `{"declined_driver_id":"` + d.ID.String() + `"}`},
		{4, "REQUESTED", `{"timed_out_driver_id":"` + d.ID.String() + `"}`},
		{5, "CANCELLED", `{"released_driver_id":"` + d.ID.String() + `"}`},
	}
	for _, fb := range fallbacks {
		if _, err := pgPool.Exec(ctx, `
			INSERT INTO trip_events (trip_id, trip_version, from_status, to_status, actor_type, payload)
			VALUES ($1, $2, 'MATCHED', $3, 'SYSTEM', $4::jsonb)
		`, tripID, fb.ver, fb.toStat, fb.payload); err != nil {
			t.Fatalf("insert fallback event v%d: %v", fb.ver, err)
		}
	}

	if _, err := dispatcher.DispatchOnce(ctx); err != nil {
		t.Fatalf("dispatch fallback events: %v", err)
	}
	for _, fb := range fallbacks {
		rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, raw, err := driverConn.Read(rctx)
		cancel()
		if err != nil {
			t.Fatalf("driver read fallback v%d: %v", fb.ver, err)
		}
		var gotDriver outbox.DriverEvent
		if err := json.Unmarshal(raw, &gotDriver); err != nil {
			t.Fatalf("unmarshal driver fallback v%d: %v", fb.ver, err)
		}
		if int(gotDriver.TripVersion) != fb.ver || gotDriver.Status != fb.toStat {
			t.Fatalf("expected v%d %s, got %+v", fb.ver, fb.toStat, gotDriver)
		}
	}
}
