package driver_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
)

func TestPostgresStore_Integration(t *testing.T) {
	dsn := os.Getenv("ROUTESYNC_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ROUTESYNC_TEST_POSTGRES_DSN not set; skipping Postgres integration tests")
	}

	ctx := context.Background()
	pool, err := postgres.New(ctx, postgres.Config{
		DSN:            dsn,
		ConnectTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	store := driver.NewPostgresStore(pool, 2*time.Second)
	plate := "INT-" + uuid.NewString()[:8]

	created, err := store.Create(ctx, driver.CreateParams{
		FullName:     "Integration Driver",
		VehiclePlate: plate,
	})
	if err != nil {
		t.Fatalf("create driver: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM trip_events WHERE trip_id IN (SELECT id FROM trips WHERE driver_id = $1)`, created.ID)
		_, _ = pool.Exec(context.Background(), `UPDATE drivers SET active_trip_id = NULL, availability_status = 'OFFLINE' WHERE id = $1`, created.ID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM trips WHERE driver_id = $1`, created.ID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM drivers WHERE id = $1`, created.ID)
	})

	if created.AvailabilityStatus != driver.StatusOffline {
		t.Fatalf("expected initial status OFFLINE, got %s", created.AvailabilityStatus)
	}

	// Duplicate vehicle plate fails with ErrAlreadyExists
	if _, err := store.Create(ctx, driver.CreateParams{
		FullName:     "Duplicate",
		VehiclePlate: plate,
	}); !errors.Is(err, driver.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists, got %v", err)
	}

	// GetByID returns created driver
	fetched, err := store.GetByID(ctx, created.ID)
	if err != nil {
		t.Fatalf("get driver: %v", err)
	}
	if fetched.ID != created.ID || fetched.VehiclePlate != plate {
		t.Fatalf("fetched mismatch: %+v", fetched)
	}

	// SetAvailability -> AVAILABLE succeeds
	updated, err := store.SetAvailability(ctx, created.ID, driver.StatusAvailable)
	if err != nil {
		t.Fatalf("set available: %v", err)
	}
	if updated.AvailabilityStatus != driver.StatusAvailable || updated.Version != 2 {
		t.Fatalf("unexpected updated driver: %+v", updated)
	}

	// Insert two riders for active-trip unique violation test
	rider1 := uuid.New()
	rider2 := uuid.New()
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM riders WHERE id = ANY($1)`, []uuid.UUID{rider1, rider2})
	})
	if _, err := pool.Exec(ctx, `INSERT INTO riders (id, full_name, email) VALUES ($1, 'R1', $2), ($3, 'R2', $4)`,
		rider1, rider1.String()+"@example.test", rider2, rider2.String()+"@example.test"); err != nil {
		t.Fatalf("insert riders: %v", err)
	}

	// Insert first active trip and move driver to ON_TRIP atomically
	trip1 := uuid.New()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO trips (id, rider_id, driver_id, status, pickup_lat, pickup_lon, idempotency_key, matched_at, offer_expires_at)
		VALUES ($1, $2, $3, 'MATCHED', 12.9716, 77.5946, $4, NOW(), NOW() + INTERVAL '30 seconds')
	`, trip1, rider1, created.ID, "idem-"+trip1.String()); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert trip1: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE drivers SET availability_status = 'ON_TRIP', active_trip_id = $2 WHERE id = $1
	`, created.ID, trip1); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("update driver ON_TRIP: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit tx: %v", err)
	}

	// SetAvailability -> AVAILABLE while ON_TRIP must return ErrInvalidTransition
	if _, err := store.SetAvailability(ctx, created.ID, driver.StatusAvailable); !errors.Is(err, driver.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition when ON_TRIP, got %v", err)
	}

	// Second active trip for same driver must fail with SQLSTATE 23505 (uq_trips_active_driver)
	trip2 := uuid.New()
	_, err = pool.Exec(ctx, `
		INSERT INTO trips (id, rider_id, driver_id, status, pickup_lat, pickup_lon, idempotency_key, matched_at, offer_expires_at)
		VALUES ($1, $2, $3, 'MATCHED', 12.9716, 77.5946, $4, NOW(), NOW() + INTERVAL '30 seconds')
	`, trip2, rider2, created.ID, "idem-"+trip2.String())
	if err == nil {
		t.Fatalf("expected unique violation for second active trip on same driver, got nil")
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" || pgErr.ConstraintName != "uq_trips_active_driver" {
		t.Fatalf("expected 23505 on uq_trips_active_driver, got %v", err)
	}
}
