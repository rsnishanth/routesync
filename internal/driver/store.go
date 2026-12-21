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

	"github.com/rsnishanth/routesync/internal/platform/postgres"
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
	pool             *pgxpool.Pool
	timeout          time.Duration
	acquireTimeout   time.Duration
	onAcquireTimeout func()
}

// NewPostgresStore creates a PostgresStore using the given pool and per-query timeout.
func NewPostgresStore(pool *pgxpool.Pool, queryTimeout time.Duration) *PostgresStore {
	if queryTimeout <= 0 {
		queryTimeout = 500 * time.Millisecond
	}
	return &PostgresStore{
		pool:           pool,
		timeout:        queryTimeout,
		acquireTimeout: postgres.DefaultPoolAcquireTimeout,
	}
}

// WithAcquireTimeout configures the pool acquire deadline and timeout callback.
func (s *PostgresStore) WithAcquireTimeout(d time.Duration, onTimeout func()) *PostgresStore {
	if d > 0 {
		s.acquireTimeout = d
	}
	s.onAcquireTimeout = onTimeout
	return s
}

func (s *PostgresStore) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	return postgres.AcquireWithTimeout(ctx, s.pool, s.acquireTimeout, s.onAcquireTimeout)
}

// Create inserts a new driver starting in OFFLINE status.
func (s *PostgresStore) Create(ctx context.Context, p CreateParams) (Driver, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Driver{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	id := uuid.New()
	const query = `
		INSERT INTO drivers (id, full_name, vehicle_plate, availability_status)
		VALUES ($1, $2, $3, 'OFFLINE')
		RETURNING id, full_name, vehicle_plate, availability_status, active_trip_id, last_seen_at, version, created_at, updated_at
	`

	d, err := scanDriver(conn.QueryRow(qctx, query, id, p.FullName, p.VehiclePlate))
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
	conn, err := s.acquire(ctx)
	if err != nil {
		return Driver{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT id, full_name, vehicle_plate, availability_status, active_trip_id, last_seen_at, version, created_at, updated_at
		FROM drivers
		WHERE id = $1
	`

	d, err := scanDriver(conn.QueryRow(qctx, query, id))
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

	conn, err := s.acquire(ctx)
	if err != nil {
		return Driver{}, err
	}
	defer conn.Release()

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

	d, err := scanDriver(conn.QueryRow(qctx, updateQuery, id, string(status)))
	if err == nil {
		return d, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Driver{}, fmt.Errorf("update driver availability: %w", err)
	}

	// Distinguish 404 (not found) from 409 (driver is ON_TRIP).
	const existsQuery = `SELECT availability_status FROM drivers WHERE id = $1`
	var current string
	if checkErr := conn.QueryRow(qctx, existsQuery, id).Scan(&current); checkErr != nil {
		if errors.Is(checkErr, pgx.ErrNoRows) {
			return Driver{}, ErrNotFound
		}
		return Driver{}, fmt.Errorf("check driver status after conditional update: %w", checkErr)
	}
	return Driver{}, ErrInvalidTransition
}

// AvailableDriverSummary holds the minimal fields needed by the stale-driver reconciler.
type AvailableDriverSummary struct {
	ID         uuid.UUID
	LastSeenAt *time.Time
	UpdatedAt  time.Time
}

// ListOnTripIDs returns the IDs of all drivers currently in ON_TRIP status.
func (s *PostgresStore) ListOnTripIDs(ctx context.Context) ([]uuid.UUID, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT id
		FROM drivers
		WHERE availability_status = 'ON_TRIP'
		ORDER BY id
	`

	rows, err := conn.Query(qctx, query)
	if err != nil {
		return nil, fmt.Errorf("list ON_TRIP drivers: %w", err)
	}
	defer rows.Close()

	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan ON_TRIP driver id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate ON_TRIP drivers: %w", err)
	}
	return ids, nil
}

// ListAvailableIDs returns the IDs of all drivers currently in AVAILABLE status.
func (s *PostgresStore) ListAvailableIDs(ctx context.Context) ([]uuid.UUID, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT id
		FROM drivers
		WHERE availability_status = 'AVAILABLE'
		ORDER BY id
	`

	rows, err := conn.Query(qctx, query)
	if err != nil {
		return nil, fmt.Errorf("list AVAILABLE drivers: %w", err)
	}
	defer rows.Close()

	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan AVAILABLE driver id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate AVAILABLE drivers: %w", err)
	}
	return ids, nil
}

// ListAvailableBatch returns up to limit AVAILABLE drivers ordered by last_seen_at ASC NULLS FIRST, id ASC.
// When hasCursor is false it starts from the beginning; otherwise it resumes strictly after (afterLastSeen, afterID).
func (s *PostgresStore) ListAvailableBatch(ctx context.Context, hasCursor bool, afterLastSeen *time.Time, afterID uuid.UUID, limit int) ([]AvailableDriverSummary, error) {
	if limit <= 0 {
		limit = 500
	}

	conn, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var rows pgx.Rows
	switch {
	case !hasCursor:
		const query = `
			SELECT id, last_seen_at, updated_at
			FROM drivers
			WHERE availability_status = 'AVAILABLE'
			ORDER BY last_seen_at ASC NULLS FIRST, id ASC
			LIMIT $1
		`
		rows, err = conn.Query(qctx, query, limit)
	case afterLastSeen == nil:
		const query = `
			SELECT id, last_seen_at, updated_at
			FROM drivers
			WHERE availability_status = 'AVAILABLE'
			  AND ((last_seen_at IS NULL AND id > $1) OR last_seen_at IS NOT NULL)
			ORDER BY last_seen_at ASC NULLS FIRST, id ASC
			LIMIT $2
		`
		rows, err = conn.Query(qctx, query, afterID, limit)
	default:
		const query = `
			SELECT id, last_seen_at, updated_at
			FROM drivers
			WHERE availability_status = 'AVAILABLE'
			  AND (last_seen_at > $1 OR (last_seen_at = $1 AND id > $2))
			ORDER BY last_seen_at ASC NULLS FIRST, id ASC
			LIMIT $3
		`
		rows, err = conn.Query(qctx, query, *afterLastSeen, afterID, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("list AVAILABLE drivers batch: %w", err)
	}
	defer rows.Close()

	var out []AvailableDriverSummary
	for rows.Next() {
		var item AvailableDriverSummary
		if err := rows.Scan(&item.ID, &item.LastSeenAt, &item.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan AVAILABLE driver: %w", err)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate AVAILABLE drivers batch: %w", err)
	}
	return out, nil
}

// UpdateLastSeenBatch updates last_seen_at (never GPS coordinates) for drivers whose Redis heartbeat is newer.
func (s *PostgresStore) UpdateLastSeenBatch(ctx context.Context, ids []uuid.UUID, seenAt []time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	if len(ids) != len(seenAt) {
		return fmt.Errorf("ids and seenAt length mismatch: %d != %d", len(ids), len(seenAt))
	}

	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		UPDATE drivers d
		SET last_seen_at = u.seen_at
		FROM unnest($1::uuid[], $2::timestamptz[]) AS u(id, seen_at)
		WHERE d.id = u.id
		  AND (d.last_seen_at IS NULL OR d.last_seen_at < u.seen_at)
	`
	if _, err := conn.Exec(qctx, query, ids, seenAt); err != nil {
		return fmt.Errorf("update driver last_seen_at batch: %w", err)
	}
	return nil
}

// MarkStaleOffline transitions AVAILABLE drivers (with no active trip) to OFFLINE.
// ON_TRIP drivers are never modified.
func (s *PostgresStore) MarkStaleOffline(ctx context.Context, ids []uuid.UUID) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}

	conn, err := s.acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		UPDATE drivers
		SET availability_status = 'OFFLINE',
		    version = version + 1,
		    updated_at = NOW()
		WHERE id = ANY($1::uuid[])
		  AND availability_status = 'AVAILABLE'
		  AND active_trip_id IS NULL
	`
	tag, err := conn.Exec(qctx, query, ids)
	if err != nil {
		return 0, fmt.Errorf("mark stale drivers OFFLINE: %w", err)
	}
	return tag.RowsAffected(), nil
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
