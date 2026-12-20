package driver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// AvailabilityStatus matches the CHECK constraint on drivers.availability_status.
type AvailabilityStatus string

const (
	StatusOffline   AvailabilityStatus = "OFFLINE"
	StatusAvailable AvailabilityStatus = "AVAILABLE"
	StatusOnTrip    AvailabilityStatus = "ON_TRIP"
)

var (
	ErrNotFound          = errors.New("driver not found")
	ErrAlreadyExists     = errors.New("vehicle plate already exists")
	ErrInvalidTransition = errors.New("cannot change availability while driver is ON_TRIP")
	ErrInvalidStatus     = errors.New("availability status must be AVAILABLE or OFFLINE")
)

// Driver represents a row in the drivers table (no GPS coordinates stored in Postgres).
type Driver struct {
	ID                 uuid.UUID          `json:"id"`
	FullName           string             `json:"full_name"`
	VehiclePlate       string             `json:"vehicle_plate"`
	AvailabilityStatus AvailabilityStatus `json:"availability_status"`
	ActiveTripID       *uuid.UUID         `json:"active_trip_id,omitempty"`
	LastSeenAt         *time.Time         `json:"last_seen_at,omitempty"`
	Version            int64              `json:"version"`
	CreatedAt          time.Time          `json:"created_at"`
	UpdatedAt          time.Time          `json:"updated_at"`
}

// CreateParams holds validated fields for creating a driver.
type CreateParams struct {
	FullName     string
	VehiclePlate string
}

// PostgresStore persists drivers in PostgreSQL using parameterized queries and bounded timeouts.
type PostgresStore struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

// NewPostgresStore creates a PostgresStore using the given pool and per-query timeout.
func NewPostgresStore(pool *pgxpool.Pool, queryTimeout time.Duration) *PostgresStore {
	if queryTimeout <= 0 {
		queryTimeout = 500 * time.Millisecond
	}
	return &PostgresStore{
		pool:    pool,
		timeout: queryTimeout,
	}
}

// Create inserts a new driver starting in OFFLINE status.
func (s *PostgresStore) Create(ctx context.Context, p CreateParams) (Driver, error) {
	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	id := uuid.New()
	const query = `
		INSERT INTO drivers (id, full_name, vehicle_plate, availability_status)
		VALUES ($1, $2, $3, 'OFFLINE')
		RETURNING id, full_name, vehicle_plate, availability_status, active_trip_id, last_seen_at, version, created_at, updated_at
	`

	d, err := scanDriver(s.pool.QueryRow(qctx, query, id, p.FullName, p.VehiclePlate))
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Driver{}, ErrAlreadyExists
		}
		return Driver{}, fmt.Errorf("insert driver: %w", err)
	}
	return d, nil
}

// GetByID returns a single driver by ID.
func (s *PostgresStore) GetByID(ctx context.Context, id uuid.UUID) (Driver, error) {
	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT id, full_name, vehicle_plate, availability_status, active_trip_id, last_seen_at, version, created_at, updated_at
		FROM drivers
		WHERE id = $1
	`

	d, err := scanDriver(s.pool.QueryRow(qctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Driver{}, ErrNotFound
		}
		return Driver{}, fmt.Errorf("select driver: %w", err)
	}
	return d, nil
}

// SetAvailability conditionally updates a driver between OFFLINE and AVAILABLE.
// Transitioning from ON_TRIP is rejected at the SQL WHERE clause (no read-then-write).
func (s *PostgresStore) SetAvailability(ctx context.Context, id uuid.UUID, status AvailabilityStatus) (Driver, error) {
	if status != StatusAvailable && status != StatusOffline {
		return Driver{}, ErrInvalidStatus
	}

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const updateQuery = `
		UPDATE drivers
		SET availability_status = $2,
		    version = version + 1,
		    updated_at = NOW()
		WHERE id = $1
		  AND availability_status IN ('OFFLINE', 'AVAILABLE')
		  AND active_trip_id IS NULL
		RETURNING id, full_name, vehicle_plate, availability_status, active_trip_id, last_seen_at, version, created_at, updated_at
	`

	d, err := scanDriver(s.pool.QueryRow(qctx, updateQuery, id, string(status)))
	if err == nil {
		return d, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Driver{}, fmt.Errorf("update driver availability: %w", err)
	}

	// Distinguish 404 (not found) from 409 (driver is ON_TRIP).
	const existsQuery = `SELECT availability_status FROM drivers WHERE id = $1`
	var current string
	if checkErr := s.pool.QueryRow(qctx, existsQuery, id).Scan(&current); checkErr != nil {
		if errors.Is(checkErr, pgx.ErrNoRows) {
			return Driver{}, ErrNotFound
		}
		return Driver{}, fmt.Errorf("check driver status after conditional update: %w", checkErr)
	}
	return Driver{}, ErrInvalidTransition
}

func scanDriver(row pgx.Row) (Driver, error) {
	var d Driver
	var status string
	if err := row.Scan(
		&d.ID,
		&d.FullName,
		&d.VehiclePlate,
		&status,
		&d.ActiveTripID,
		&d.LastSeenAt,
		&d.Version,
		&d.CreatedAt,
		&d.UpdatedAt,
	); err != nil {
		return Driver{}, err
	}
	d.AvailabilityStatus = AvailabilityStatus(status)
	return d, nil
}
