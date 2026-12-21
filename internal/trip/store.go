package trip

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
)

// Status matches the CHECK constraint on trips.status.
type Status string

const (
	StatusRequested     Status = "REQUESTED"
	StatusMatched       Status = "MATCHED"
	StatusAccepted      Status = "ACCEPTED"
	StatusInProgress    Status = "IN_PROGRESS"
	StatusCompleted     Status = "COMPLETED"
	StatusCancelled     Status = "CANCELLED"
	StatusNoDriverFound Status = "NO_DRIVER_FOUND"
)

var (
	ErrNotFound             = errors.New("trip not found")
	ErrForbidden            = errors.New("forbidden for this trip")
	ErrInvalidTripState     = errors.New("invalid trip state for transition")
	ErrOfferExpired         = errors.New("trip offer has expired")
	ErrActiveTripExists     = errors.New("rider already has an active trip")
	ErrIdempotencyKeyReused = errors.New("idempotency key reused with different request payload")
	ErrDuplicateIdempotency = errors.New("duplicate idempotency key")
	ErrClaimConflict        = errors.New("driver claim conflict")
	ErrNoDriverFound        = errors.New("no available driver found")
)

// Trip represents a row in the trips table. API JSON uses pickup_lng / dropoff_lng;
// PostgreSQL columns are pickup_lon / dropoff_lon.
type Trip struct {
	ID                uuid.UUID   `json:"id"`
	RiderID           uuid.UUID   `json:"rider_id"`
	DriverID          *uuid.UUID  `json:"driver_id,omitempty"`
	Status            Status      `json:"status"`
	PickupLat         float64     `json:"pickup_lat"`
	PickupLng         float64     `json:"pickup_lng"`
	DropoffLat        *float64    `json:"dropoff_lat,omitempty"`
	DropoffLng        *float64    `json:"dropoff_lng,omitempty"`
	PickupDistanceM   *int        `json:"pickup_distance_m,omitempty"`
	IdempotencyKey    string      `json:"idempotency_key"`
	MatchAttempts     int16       `json:"match_attempts"`
	ExcludedDriverIDs []uuid.UUID `json:"excluded_driver_ids"`
	OfferExpiresAt    *time.Time  `json:"offer_expires_at,omitempty"`
	CancelledBy       *string     `json:"cancelled_by,omitempty"`
	CancelReason      *string     `json:"cancel_reason,omitempty"`
	Version           int32       `json:"version"`
	RequestedAt       time.Time   `json:"requested_at"`
	MatchedAt         *time.Time  `json:"matched_at,omitempty"`
	AcceptedAt        *time.Time  `json:"accepted_at,omitempty"`
	StartedAt         *time.Time  `json:"started_at,omitempty"`
	CompletedAt       *time.Time  `json:"completed_at,omitempty"`
	CancelledAt       *time.Time  `json:"cancelled_at,omitempty"`
	UpdatedAt         time.Time   `json:"updated_at"`
}

// CreateTripParams holds validated coordinates for POST /v1/trips.
type CreateTripParams struct {
	PickupLat  float64
	PickupLng  float64
	DropoffLat *float64
	DropoffLng *float64
}

// IdempotencyRecord stores a cached HTTP response for POST /v1/trips.
type IdempotencyRecord struct {
	RequestHash    string
	TripID         *uuid.UUID
	ResponseStatus int
	ResponseBody   json.RawMessage
}

// TransitionResult holds the updated trip and any driver ID affected by a release/timeout.
type TransitionResult struct {
	Trip             Trip
	ReleasedDriverID *uuid.UUID
}

// PostgresStore persists trips, trip_events, and idempotency_keys in PostgreSQL.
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

// CountPendingOffers returns the current number of trips in MATCHED (offer pending) state.
func (s *PostgresStore) CountPendingOffers(ctx context.Context) (int, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var count int
	if err := conn.QueryRow(qctx, `SELECT COUNT(*) FROM trips WHERE status = 'MATCHED'`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count pending offers: %w", err)
	}
	return count, nil
}

const tripColumns = `id, rider_id, driver_id, status, pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
	pickup_distance_m, idempotency_key, match_attempts, excluded_driver_ids, offer_expires_at,
	cancelled_by, cancel_reason, version, requested_at, matched_at, accepted_at, started_at,
	completed_at, cancelled_at, updated_at`

func scanTrip(row pgx.Row) (Trip, error) {
	var t Trip
	var status string
	if err := row.Scan(
		&t.ID,
		&t.RiderID,
		&t.DriverID,
		&status,
		&t.PickupLat,
		&t.PickupLng,
		&t.DropoffLat,
		&t.DropoffLng,
		&t.PickupDistanceM,
		&t.IdempotencyKey,
		&t.MatchAttempts,
		&t.ExcludedDriverIDs,
		&t.OfferExpiresAt,
		&t.CancelledBy,
		&t.CancelReason,
		&t.Version,
		&t.RequestedAt,
		&t.MatchedAt,
		&t.AcceptedAt,
		&t.StartedAt,
		&t.CompletedAt,
		&t.CancelledAt,
		&t.UpdatedAt,
	); err != nil {
		return Trip{}, err
	}
	t.Status = Status(status)
	if t.ExcludedDriverIDs == nil {
		t.ExcludedDriverIDs = []uuid.UUID{}
	}
	return t, nil
}

// LookupIdempotency fetches an existing stored response for (riderID, idempotencyKey).
func (s *PostgresStore) LookupIdempotency(ctx context.Context, riderID uuid.UUID, idempotencyKey string) (IdempotencyRecord, bool, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return IdempotencyRecord{}, false, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT request_hash, trip_id, response_status, response_body
		FROM idempotency_keys
		WHERE rider_id = $1
		  AND idempotency_key = $2
		  AND expires_at > NOW()
	`
	var rec IdempotencyRecord
	err = conn.QueryRow(qctx, query, riderID, idempotencyKey).Scan(
		&rec.RequestHash,
		&rec.TripID,
		&rec.ResponseStatus,
		&rec.ResponseBody,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return IdempotencyRecord{}, false, nil
		}
		return IdempotencyRecord{}, false, fmt.Errorf("lookup idempotency key: %w", err)
	}
	return rec, true, nil
}

// ClaimInitialTrip atomically claims the highest-ranked available candidate via FOR UPDATE SKIP LOCKED,
// inserts the MATCHED trip, updates the driver to ON_TRIP, writes trip_events, and stores the 201
// response in idempotency_keys — all in one SQL statement and transaction.
// Returns (trip, true, nil) on claim, (Trip{}, false, nil) if all candidates were unavailable/locked.
func (s *PostgresStore) ClaimInitialTrip(
	ctx context.Context,
	tripID uuid.UUID,
	riderID uuid.UUID,
	p CreateTripParams,
	idempotencyKey string,
	requestHash string,
	candidates []location.Candidate,
	offerTTL time.Duration,
	idempotencyTTL time.Duration,
) (Trip, bool, error) {
	if len(candidates) == 0 {
		return Trip{}, false, nil
	}

	candIDs := make([]uuid.UUID, len(candidates))
	candDists := make([]int32, len(candidates))
	for i, c := range candidates {
		candIDs[i] = c.DriverID
		candDists[i] = int32(c.DistanceM)
	}
	excluded := []uuid.UUID{}
	offerMS := offerTTL.Milliseconds()
	idemSec := idempotencyTTL.Seconds()

	conn, err := s.acquire(ctx)
	if err != nil {
		return Trip{}, false, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH ranked_candidates AS (
			SELECT c.driver_id, c.dist_m, c.ord
			FROM unnest($1::uuid[], $2::int[]) WITH ORDINALITY AS c(driver_id, dist_m, ord)
		),
		locked_driver AS (
			SELECT d.id, rc.dist_m
			FROM drivers d
			JOIN ranked_candidates rc ON rc.driver_id = d.id
			WHERE d.availability_status = 'AVAILABLE'
			  AND d.active_trip_id IS NULL
			  AND NOT (d.id = ANY($11::uuid[]))
			ORDER BY rc.ord
			LIMIT 1
			FOR UPDATE OF d SKIP LOCKED
		),
		inserted_trip AS (
			INSERT INTO trips (
				id, rider_id, driver_id, status,
				pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
				pickup_distance_m, idempotency_key, match_attempts,
				matched_at, offer_expires_at
			)
			SELECT
				$3::uuid, $4::uuid, ld.id, 'MATCHED',
				$5, $6, $7, $8,
				ld.dist_m, $9, 1,
				NOW(), NOW() + ($12::bigint * INTERVAL '1 millisecond')
			FROM locked_driver ld
			RETURNING *
		),
		updated_driver AS (
			UPDATE drivers d
			SET availability_status = 'ON_TRIP',
			    active_trip_id      = it.id,
			    version             = d.version + 1,
			    updated_at          = NOW()
			FROM inserted_trip it
			WHERE d.id = it.driver_id
			RETURNING d.id
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, payload
			)
			SELECT
				it.id, it.version, 'REQUESTED', 'MATCHED',
				'SYSTEM', NULL,
				jsonb_build_object(
					'driver_id', it.driver_id,
					'pickup_distance_m', it.pickup_distance_m,
					'offer_expires_at', it.offer_expires_at
				)
			FROM inserted_trip it
			RETURNING id
		),
		inserted_idem AS (
			INSERT INTO idempotency_keys (
				rider_id, idempotency_key, request_hash, trip_id,
				response_status, response_body, expires_at
			)
			SELECT
				it.rider_id, it.idempotency_key, $10, it.id,
				201,
				jsonb_build_object(
					'id', it.id,
					'rider_id', it.rider_id,
					'driver_id', it.driver_id,
					'status', it.status,
					'pickup_lat', it.pickup_lat,
					'pickup_lng', it.pickup_lon,
					'dropoff_lat', it.dropoff_lat,
					'dropoff_lng', it.dropoff_lon,
					'pickup_distance_m', it.pickup_distance_m,
					'idempotency_key', it.idempotency_key,
					'match_attempts', it.match_attempts,
					'excluded_driver_ids', it.excluded_driver_ids,
					'offer_expires_at', it.offer_expires_at,
					'version', it.version,
					'requested_at', it.requested_at,
					'matched_at', it.matched_at,
					'updated_at', it.updated_at
				),
				NOW() + ($13::double precision * INTERVAL '1 second')
			FROM inserted_trip it
			RETURNING rider_id
		)
		SELECT ` + tripColumns + ` FROM inserted_trip
	`

	t, err := scanTrip(conn.QueryRow(qctx, query,
		candIDs, candDists, tripID, riderID,
		p.PickupLat, p.PickupLng, p.DropoffLat, p.DropoffLng,
		idempotencyKey, requestHash, excluded, offerMS, idemSec,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Trip{}, false, nil
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			switch pgErr.ConstraintName {
			case "idempotency_keys_pkey", "uq_trips_rider_idempotency":
				return Trip{}, false, ErrDuplicateIdempotency
			case "uq_trips_active_rider":
				return Trip{}, false, ErrActiveTripExists
			case "uq_trips_active_driver":
				return Trip{}, false, ErrClaimConflict
			}
		}
		return Trip{}, false, fmt.Errorf("claim initial trip: %w", err)
	}
	return t, true, nil
}

// RecordNoDriverFound atomically records a NO_DRIVER_FOUND trip, its trip_events row, and its
// 409 response in idempotency_keys.
func (s *PostgresStore) RecordNoDriverFound(
	ctx context.Context,
	tripID uuid.UUID,
	riderID uuid.UUID,
	p CreateTripParams,
	idempotencyKey string,
	requestHash string,
	responseBody json.RawMessage,
	idempotencyTTL time.Duration,
) error {
	idemSec := idempotencyTTL.Seconds()
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH inserted_trip AS (
			INSERT INTO trips (
				id, rider_id, driver_id, status,
				pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
				idempotency_key, match_attempts
			)
			VALUES ($1, $2, NULL, 'NO_DRIVER_FOUND', $3, $4, $5, $6, $7, 0)
			RETURNING *
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, reason, payload
			)
			SELECT it.id, it.version, 'REQUESTED', 'NO_DRIVER_FOUND', 'SYSTEM', NULL, 'no_driver_found', '{}'::jsonb
			FROM inserted_trip it
			RETURNING id
		),
		inserted_idem AS (
			INSERT INTO idempotency_keys (
				rider_id, idempotency_key, request_hash, trip_id,
				response_status, response_body, expires_at
			)
			SELECT it.rider_id, it.idempotency_key, $8, it.id, 409, $9::jsonb,
			       NOW() + ($10::double precision * INTERVAL '1 second')
			FROM inserted_trip it
			RETURNING rider_id
		)
		SELECT id FROM inserted_trip
	`

	var id uuid.UUID
	err = conn.QueryRow(qctx, query,
		tripID, riderID, p.PickupLat, p.PickupLng, p.DropoffLat, p.DropoffLng,
		idempotencyKey, requestHash, responseBody, idemSec,
	).Scan(&id)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			switch pgErr.ConstraintName {
			case "idempotency_keys_pkey", "uq_trips_rider_idempotency":
				return ErrDuplicateIdempotency
			case "uq_trips_active_rider":
				return ErrActiveTripExists
			}
		}
		return fmt.Errorf("record NO_DRIVER_FOUND trip: %w", err)
	}
	return nil
}

// RematchClaim atomically claims the highest-ranked available candidate for an existing REQUESTED trip,
// skipping drivers listed in trips.excluded_driver_ids.
func (s *PostgresStore) RematchClaim(
	ctx context.Context,
	tripID uuid.UUID,
	candidates []location.Candidate,
	offerTTL time.Duration,
) (Trip, bool, error) {
	if len(candidates) == 0 {
		return Trip{}, false, nil
	}

	candIDs := make([]uuid.UUID, len(candidates))
	candDists := make([]int32, len(candidates))
	for i, c := range candidates {
		candIDs[i] = c.DriverID
		candDists[i] = int32(c.DistanceM)
	}
	offerMS := offerTTL.Milliseconds()

	conn, err := s.acquire(ctx)
	if err != nil {
		return Trip{}, false, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH target_trip AS (
			SELECT id, excluded_driver_ids
			FROM trips
			WHERE id = $3
			  AND status = 'REQUESTED'
			FOR UPDATE
		),
		ranked_candidates AS (
			SELECT c.driver_id, c.dist_m, c.ord
			FROM unnest($1::uuid[], $2::int[]) WITH ORDINALITY AS c(driver_id, dist_m, ord)
		),
		locked_driver AS (
			SELECT d.id, rc.dist_m
			FROM drivers d
			JOIN ranked_candidates rc ON rc.driver_id = d.id
			CROSS JOIN target_trip tt
			WHERE d.availability_status = 'AVAILABLE'
			  AND d.active_trip_id IS NULL
			  AND NOT (d.id = ANY(tt.excluded_driver_ids))
			ORDER BY rc.ord
			LIMIT 1
			FOR UPDATE OF d SKIP LOCKED
		),
		updated_trip AS (
			UPDATE trips t
			SET driver_id         = ld.id,
			    status            = 'MATCHED',
			    pickup_distance_m = ld.dist_m,
			    match_attempts    = t.match_attempts + 1,
			    matched_at        = NOW(),
			    offer_expires_at  = NOW() + ($4::bigint * INTERVAL '1 millisecond'),
			    version           = t.version + 1,
			    updated_at        = NOW()
			FROM locked_driver ld
			WHERE t.id = $3
			  AND t.status = 'REQUESTED'
			RETURNING t.*
		),
		updated_driver AS (
			UPDATE drivers d
			SET availability_status = 'ON_TRIP',
			    active_trip_id      = ut.id,
			    version             = d.version + 1,
			    updated_at          = NOW()
			FROM updated_trip ut
			WHERE d.id = ut.driver_id
			RETURNING d.id
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, payload
			)
			SELECT
				ut.id, ut.version, 'REQUESTED', 'MATCHED',
				'SYSTEM', NULL,
				jsonb_build_object(
					'driver_id', ut.driver_id,
					'pickup_distance_m', ut.pickup_distance_m,
					'offer_expires_at', ut.offer_expires_at,
					'match_attempts', ut.match_attempts
				)
			FROM updated_trip ut
			RETURNING id
		)
		SELECT ` + tripColumns + ` FROM updated_trip
	`

	t, err := scanTrip(conn.QueryRow(qctx, query, candIDs, candDists, tripID, offerMS))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Trip{}, false, nil
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "uq_trips_active_driver" {
			return Trip{}, false, ErrClaimConflict
		}
		return Trip{}, false, fmt.Errorf("rematch claim: %w", err)
	}
	return t, true, nil
}

// MarkRematchNoDriverFound transitions a REQUESTED trip to NO_DRIVER_FOUND and records trip_events.
func (s *PostgresStore) MarkRematchNoDriverFound(ctx context.Context, tripID uuid.UUID, reason string) (Trip, bool, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Trip{}, false, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH updated_trip AS (
			UPDATE trips
			SET status            = 'NO_DRIVER_FOUND',
			    driver_id         = NULL,
			    pickup_distance_m = NULL,
			    offer_expires_at  = NULL,
			    version           = version + 1,
			    updated_at        = NOW()
			WHERE id = $1
			  AND status = 'REQUESTED'
			RETURNING *
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, reason, payload
			)
			SELECT ut.id, ut.version, 'REQUESTED', 'NO_DRIVER_FOUND', 'SYSTEM', NULL, $2, '{}'::jsonb
			FROM updated_trip ut
			RETURNING id
		)
		SELECT ` + tripColumns + ` FROM updated_trip
	`
	t, err := scanTrip(conn.QueryRow(qctx, query, tripID, reason))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Trip{}, false, nil
		}
		return Trip{}, false, fmt.Errorf("mark rematch NO_DRIVER_FOUND: %w", err)
	}
	return t, true, nil
}

// GetByID returns a single trip by ID.
func (s *PostgresStore) GetByID(ctx context.Context, id uuid.UUID) (Trip, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Trip{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `SELECT ` + tripColumns + ` FROM trips WHERE id = $1`
	t, err := scanTrip(conn.QueryRow(qctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Trip{}, ErrNotFound
		}
		return Trip{}, fmt.Errorf("select trip: %w", err)
	}
	return t, nil
}

// GetActiveForRider returns the rider's current active trip if any.
func (s *PostgresStore) GetActiveForRider(ctx context.Context, riderID uuid.UUID) (Trip, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Trip{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT ` + tripColumns + `
		FROM trips
		WHERE rider_id = $1
		  AND status IN ('REQUESTED', 'MATCHED', 'ACCEPTED', 'IN_PROGRESS')
		LIMIT 1
	`
	t, err := scanTrip(conn.QueryRow(qctx, query, riderID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Trip{}, ErrNotFound
		}
		return Trip{}, fmt.Errorf("select active rider trip: %w", err)
	}
	return t, nil
}

// GetActiveForDriver returns the driver's current active trip if any.
func (s *PostgresStore) GetActiveForDriver(ctx context.Context, driverID uuid.UUID) (Trip, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Trip{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT ` + tripColumns + `
		FROM trips
		WHERE driver_id = $1
		  AND status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')
		LIMIT 1
	`
	t, err := scanTrip(conn.QueryRow(qctx, query, driverID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Trip{}, ErrNotFound
		}
		return Trip{}, fmt.Errorf("select active driver trip: %w", err)
	}
	return t, nil
}

// AcceptOffer transitions MATCHED -> ACCEPTED in SQL WHERE (checking offer_expires_at > NOW()).
func (s *PostgresStore) AcceptOffer(ctx context.Context, tripID, driverID uuid.UUID) (Trip, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Trip{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH updated_trip AS (
			UPDATE trips
			SET status           = 'ACCEPTED',
			    offer_expires_at = NULL,
			    accepted_at      = NOW(),
			    version          = version + 1,
			    updated_at       = NOW()
			WHERE id = $1
			  AND status = 'MATCHED'
			  AND driver_id = $2
			  AND offer_expires_at > NOW()
			RETURNING *
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, payload
			)
			SELECT ut.id, ut.version, 'MATCHED', 'ACCEPTED', 'DRIVER', $2, '{}'::jsonb
			FROM updated_trip ut
			RETURNING id
		)
		SELECT ` + tripColumns + ` FROM updated_trip
	`
	t, err := scanTrip(conn.QueryRow(qctx, query, tripID, driverID))
	if err == nil {
		return t, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Trip{}, fmt.Errorf("accept offer: %w", err)
	}
	return Trip{}, classifyDriverTransitionError(qctx, conn, tripID, driverID, StatusMatched, true)
}

// DeclineOffer atomically transitions MATCHED -> REQUESTED, appends driverID to excluded_driver_ids,
// releases the driver to AVAILABLE, and appends trip_events.
func (s *PostgresStore) DeclineOffer(ctx context.Context, tripID, driverID uuid.UUID) (TransitionResult, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return TransitionResult{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH updated_trip AS (
			UPDATE trips
			SET status              = 'REQUESTED',
			    driver_id           = NULL,
			    pickup_distance_m   = NULL,
			    offer_expires_at    = NULL,
			    excluded_driver_ids = CASE
			        WHEN NOT ($2::uuid = ANY(excluded_driver_ids))
			        THEN array_append(excluded_driver_ids, $2::uuid)
			        ELSE excluded_driver_ids
			    END,
			    version             = version + 1,
			    updated_at          = NOW()
			WHERE id = $1
			  AND status = 'MATCHED'
			  AND driver_id = $2
			RETURNING *
		),
		updated_driver AS (
			UPDATE drivers d
			SET availability_status = 'AVAILABLE',
			    active_trip_id      = NULL,
			    version             = d.version + 1,
			    updated_at          = NOW()
			FROM updated_trip ut
			WHERE d.id = $2
			  AND d.active_trip_id = ut.id
			RETURNING d.id
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, reason, payload
			)
			SELECT ut.id, ut.version, 'MATCHED', 'REQUESTED', 'DRIVER', $2, 'driver_declined',
			       jsonb_build_object('declined_driver_id', $2)
			FROM updated_trip ut
			RETURNING id
		)
		SELECT ` + tripColumns + ` FROM updated_trip
	`
	t, err := scanTrip(conn.QueryRow(qctx, query, tripID, driverID))
	if err == nil {
		id := driverID
		return TransitionResult{Trip: t, ReleasedDriverID: &id}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return TransitionResult{}, fmt.Errorf("decline offer: %w", err)
	}
	return TransitionResult{}, classifyDriverTransitionError(qctx, conn, tripID, driverID, StatusMatched, false)
}

// StartTrip transitions ACCEPTED -> IN_PROGRESS.
func (s *PostgresStore) StartTrip(ctx context.Context, tripID, driverID uuid.UUID) (Trip, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Trip{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH updated_trip AS (
			UPDATE trips
			SET status     = 'IN_PROGRESS',
			    started_at = NOW(),
			    version    = version + 1,
			    updated_at = NOW()
			WHERE id = $1
			  AND status = 'ACCEPTED'
			  AND driver_id = $2
			RETURNING *
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, payload
			)
			SELECT ut.id, ut.version, 'ACCEPTED', 'IN_PROGRESS', 'DRIVER', $2, '{}'::jsonb
			FROM updated_trip ut
			RETURNING id
		)
		SELECT ` + tripColumns + ` FROM updated_trip
	`
	t, err := scanTrip(conn.QueryRow(qctx, query, tripID, driverID))
	if err == nil {
		return t, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Trip{}, fmt.Errorf("start trip: %w", err)
	}
	return Trip{}, classifyDriverTransitionError(qctx, conn, tripID, driverID, StatusAccepted, false)
}

// CompleteTrip atomically transitions IN_PROGRESS -> COMPLETED and releases the driver to AVAILABLE.
func (s *PostgresStore) CompleteTrip(ctx context.Context, tripID, driverID uuid.UUID) (TransitionResult, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return TransitionResult{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH updated_trip AS (
			UPDATE trips
			SET status       = 'COMPLETED',
			    completed_at = NOW(),
			    version      = version + 1,
			    updated_at   = NOW()
			WHERE id = $1
			  AND status = 'IN_PROGRESS'
			  AND driver_id = $2
			RETURNING *
		),
		updated_driver AS (
			UPDATE drivers d
			SET availability_status = 'AVAILABLE',
			    active_trip_id      = NULL,
			    version             = d.version + 1,
			    updated_at          = NOW()
			FROM updated_trip ut
			WHERE d.id = $2
			  AND d.active_trip_id = ut.id
			RETURNING d.id
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, payload
			)
			SELECT ut.id, ut.version, 'IN_PROGRESS', 'COMPLETED', 'DRIVER', $2, '{}'::jsonb
			FROM updated_trip ut
			RETURNING id
		)
		SELECT ` + tripColumns + ` FROM updated_trip
	`
	t, err := scanTrip(conn.QueryRow(qctx, query, tripID, driverID))
	if err == nil {
		id := driverID
		return TransitionResult{Trip: t, ReleasedDriverID: &id}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return TransitionResult{}, fmt.Errorf("complete trip: %w", err)
	}
	return TransitionResult{}, classifyDriverTransitionError(qctx, conn, tripID, driverID, StatusInProgress, false)
}

// CancelTrip allows the owning rider to cancel only in REQUESTED or MATCHED.
// When cancelling from MATCHED, the assigned driver is released to AVAILABLE in the same transaction.
func (s *PostgresStore) CancelTrip(ctx context.Context, tripID, riderID uuid.UUID, reason string) (TransitionResult, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return TransitionResult{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var reasonPtr *string
	if reason != "" {
		reasonPtr = &reason
	}

	const query = `
		WITH target AS (
			SELECT id, status AS prev_status, driver_id AS prev_driver_id
			FROM trips
			WHERE id = $1
			  AND rider_id = $2
			  AND status IN ('REQUESTED', 'MATCHED')
			FOR UPDATE
		),
		updated_trip AS (
			UPDATE trips t
			SET status           = 'CANCELLED',
			    cancelled_by     = 'RIDER',
			    cancel_reason    = $3,
			    cancelled_at     = NOW(),
			    offer_expires_at = NULL,
			    version          = t.version + 1,
			    updated_at       = NOW()
			FROM target
			WHERE t.id = target.id
			RETURNING t.*, target.prev_status, target.prev_driver_id
		),
		updated_driver AS (
			UPDATE drivers d
			SET availability_status = 'AVAILABLE',
			    active_trip_id      = NULL,
			    version             = d.version + 1,
			    updated_at          = NOW()
			FROM updated_trip ut
			WHERE ut.prev_driver_id IS NOT NULL
			  AND d.id = ut.prev_driver_id
			  AND d.active_trip_id = ut.id
			RETURNING d.id
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, reason, payload
			)
			SELECT ut.id, ut.version, ut.prev_status, 'CANCELLED', 'RIDER', $2, $3,
			       CASE
			           WHEN ut.prev_driver_id IS NOT NULL
			           THEN jsonb_build_object('released_driver_id', ut.prev_driver_id)
			           ELSE '{}'::jsonb
			       END
			FROM updated_trip ut
			RETURNING id
		)
		SELECT id, rider_id, driver_id, status, pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
		       pickup_distance_m, idempotency_key, match_attempts, excluded_driver_ids, offer_expires_at,
		       cancelled_by, cancel_reason, version, requested_at, matched_at, accepted_at, started_at,
		       completed_at, cancelled_at, updated_at, prev_driver_id
		FROM updated_trip
	`

	var (
		t            Trip
		status       string
		prevDriverID *uuid.UUID
	)
	err = conn.QueryRow(qctx, query, tripID, riderID, reasonPtr).Scan(
		&t.ID, &t.RiderID, &t.DriverID, &status, &t.PickupLat, &t.PickupLng, &t.DropoffLat, &t.DropoffLng,
		&t.PickupDistanceM, &t.IdempotencyKey, &t.MatchAttempts, &t.ExcludedDriverIDs, &t.OfferExpiresAt,
		&t.CancelledBy, &t.CancelReason, &t.Version, &t.RequestedAt, &t.MatchedAt, &t.AcceptedAt, &t.StartedAt,
		&t.CompletedAt, &t.CancelledAt, &t.UpdatedAt, &prevDriverID,
	)
	if err == nil {
		t.Status = Status(status)
		if t.ExcludedDriverIDs == nil {
			t.ExcludedDriverIDs = []uuid.UUID{}
		}
		return TransitionResult{Trip: t, ReleasedDriverID: prevDriverID}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return TransitionResult{}, fmt.Errorf("cancel trip: %w", err)
	}
	return TransitionResult{}, classifyRiderCancelError(qctx, conn, tripID, riderID)
}

// ListExpiredOfferIDs returns IDs of MATCHED trips whose offer_expires_at <= NOW().
func (s *PostgresStore) ListExpiredOfferIDs(ctx context.Context, limit int) ([]uuid.UUID, error) {
	if limit <= 0 {
		limit = 100
	}
	conn, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT id
		FROM trips
		WHERE status = 'MATCHED'
		  AND offer_expires_at <= NOW()
		ORDER BY offer_expires_at ASC
		LIMIT $1
	`
	rows, err := conn.Query(qctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("list expired offers: %w", err)
	}
	defer rows.Close()

	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan expired offer id: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ListStaleRequestedTrips returns REQUESTED trips whose updated_at is older than staleAfter.
// These can occur if a process crashes or Redis fails between DeclineOffer/ExpireOffer and rematchTrip.
func (s *PostgresStore) ListStaleRequestedTrips(ctx context.Context, staleAfter time.Duration, limit int) ([]Trip, error) {
	if limit <= 0 {
		limit = 100
	}
	if staleAfter <= 0 {
		staleAfter = 10 * time.Second
	}
	conn, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT ` + tripColumns + `
		FROM trips
		WHERE status = 'REQUESTED'
		  AND updated_at <= NOW() - ($1::bigint * INTERVAL '1 millisecond')
		ORDER BY updated_at ASC
		LIMIT $2
	`
	rows, err := conn.Query(qctx, query, staleAfter.Milliseconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list stale requested trips: %w", err)
	}
	defer rows.Close()

	var trips []Trip
	for rows.Next() {
		t, err := scanTrip(rows)
		if err != nil {
			return nil, fmt.Errorf("scan stale requested trip: %w", err)
		}
		trips = append(trips, t)
	}
	return trips, rows.Err()
}

// ExpireOffer atomically transitions an expired MATCHED trip back to REQUESTED (enforcing
// offer_expires_at <= NOW() in SQL WHERE), marks the unresponsive driver OFFLINE, appends
// the driver to excluded_driver_ids, and records trip_events.
func (s *PostgresStore) ExpireOffer(ctx context.Context, tripID uuid.UUID) (TransitionResult, bool, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return TransitionResult{}, false, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		WITH target AS (
			SELECT id, driver_id AS prev_driver_id
			FROM trips
			WHERE id = $1
			  AND status = 'MATCHED'
			  AND offer_expires_at <= NOW()
			FOR UPDATE
		),
		updated_trip AS (
			UPDATE trips t
			SET status              = 'REQUESTED',
			    driver_id           = NULL,
			    pickup_distance_m   = NULL,
			    offer_expires_at    = NULL,
			    excluded_driver_ids = CASE
			        WHEN target.prev_driver_id IS NOT NULL AND NOT (target.prev_driver_id = ANY(t.excluded_driver_ids))
			        THEN array_append(t.excluded_driver_ids, target.prev_driver_id)
			        ELSE t.excluded_driver_ids
			    END,
			    version             = t.version + 1,
			    updated_at          = NOW()
			FROM target
			WHERE t.id = target.id
			RETURNING t.*, target.prev_driver_id
		),
		updated_driver AS (
			UPDATE drivers d
			SET availability_status = 'OFFLINE',
			    active_trip_id      = NULL,
			    version             = d.version + 1,
			    updated_at          = NOW()
			FROM updated_trip ut
			WHERE ut.prev_driver_id IS NOT NULL
			  AND d.id = ut.prev_driver_id
			  AND d.active_trip_id = ut.id
			RETURNING d.id
		),
		inserted_event AS (
			INSERT INTO trip_events (
				trip_id, trip_version, from_status, to_status,
				actor_type, actor_id, reason, payload
			)
			SELECT ut.id, ut.version, 'MATCHED', 'REQUESTED', 'SYSTEM', NULL, 'offer_timeout',
			       jsonb_build_object('timed_out_driver_id', ut.prev_driver_id)
			FROM updated_trip ut
			RETURNING id
		)
		SELECT id, rider_id, driver_id, status, pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
		       pickup_distance_m, idempotency_key, match_attempts, excluded_driver_ids, offer_expires_at,
		       cancelled_by, cancel_reason, version, requested_at, matched_at, accepted_at, started_at,
		       completed_at, cancelled_at, updated_at, prev_driver_id
		FROM updated_trip
	`

	var (
		t            Trip
		status       string
		prevDriverID *uuid.UUID
	)
	err = conn.QueryRow(qctx, query, tripID).Scan(
		&t.ID, &t.RiderID, &t.DriverID, &status, &t.PickupLat, &t.PickupLng, &t.DropoffLat, &t.DropoffLng,
		&t.PickupDistanceM, &t.IdempotencyKey, &t.MatchAttempts, &t.ExcludedDriverIDs, &t.OfferExpiresAt,
		&t.CancelledBy, &t.CancelReason, &t.Version, &t.RequestedAt, &t.MatchedAt, &t.AcceptedAt, &t.StartedAt,
		&t.CompletedAt, &t.CancelledAt, &t.UpdatedAt, &prevDriverID,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return TransitionResult{}, false, nil
		}
		return TransitionResult{}, false, fmt.Errorf("expire offer: %w", err)
	}
	t.Status = Status(status)
	if t.ExcludedDriverIDs == nil {
		t.ExcludedDriverIDs = []uuid.UUID{}
	}
	return TransitionResult{Trip: t, ReleasedDriverID: prevDriverID}, true, nil
}

// CleanupExpiredIdempotencyKeys deletes up to limit expired idempotency_keys rows.
func (s *PostgresStore) CleanupExpiredIdempotencyKeys(ctx context.Context, limit int) (int64, error) {
	if limit <= 0 {
		limit = 1000
	}
	conn, err := s.acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		DELETE FROM idempotency_keys
		WHERE (rider_id, idempotency_key) IN (
			SELECT rider_id, idempotency_key
			FROM idempotency_keys
			WHERE expires_at < NOW()
			LIMIT $1
		)
	`
	tag, err := conn.Exec(qctx, query, limit)
	if err != nil {
		return 0, fmt.Errorf("cleanup expired idempotency keys: %w", err)
	}
	return tag.RowsAffected(), nil
}

func classifyDriverTransitionError(ctx context.Context, conn *pgxpool.Conn, tripID, driverID uuid.UUID, required Status, checkExpiry bool) error {
	const query = `SELECT status, driver_id, offer_expires_at FROM trips WHERE id = $1`
	var (
		status    string
		curDriver *uuid.UUID
		expiresAt *time.Time
	)
	if err := conn.QueryRow(ctx, query, tripID).Scan(&status, &curDriver, &expiresAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("inspect trip after failed transition: %w", err)
	}
	if curDriver == nil || *curDriver != driverID {
		return ErrForbidden
	}
	if checkExpiry && Status(status) == required && expiresAt != nil && !expiresAt.After(time.Now()) {
		return ErrOfferExpired
	}
	return ErrInvalidTripState
}

func classifyRiderCancelError(ctx context.Context, conn *pgxpool.Conn, tripID, riderID uuid.UUID) error {
	const query = `SELECT rider_id FROM trips WHERE id = $1`
	var owner uuid.UUID
	if err := conn.QueryRow(ctx, query, tripID).Scan(&owner); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("inspect trip after failed cancel: %w", err)
	}
	if owner != riderID {
		return ErrForbidden
	}
	return ErrInvalidTripState
}
