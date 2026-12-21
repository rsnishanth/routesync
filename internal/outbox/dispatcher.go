package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/metrics"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
	"github.com/rsnishanth/routesync/internal/ws"
)

const (
	defaultBatchSize    = 100
	defaultPollInterval = 200 * time.Millisecond
	defaultTickTimeout  = 5 * time.Second
)

// EventRow represents a trip_events row joined with its owning trips metadata.
type EventRow struct {
	ID              int64
	TripID          uuid.UUID
	TripVersion     int32
	ToStatus        string
	Reason          *string
	CreatedAt       time.Time
	Payload         json.RawMessage
	RiderID         uuid.UUID
	TripDriverID    *uuid.UUID
	PickupLat       float64
	PickupLng       float64
	DropoffLat      *float64
	DropoffLng      *float64
	PickupDistanceM *int
	OfferExpiresAt  *time.Time
	CancelReason    *string
}

// RiderEvent is the role-scoped JSON payload delivered to riders.
// Never contains pickup/dropoff coordinates, excluded_driver_ids, idempotency_key, or match_attempts.
type RiderEvent struct {
	Type            string     `json:"type"`
	TripID          uuid.UUID  `json:"trip_id"`
	TripVersion     int32      `json:"trip_version"`
	Status          string     `json:"status"`
	OccurredAt      time.Time  `json:"occurred_at"`
	DriverID        *uuid.UUID `json:"driver_id,omitempty"`
	PickupDistanceM *int       `json:"pickup_distance_m,omitempty"`
	OfferExpiresAt  *time.Time `json:"offer_expires_at,omitempty"`
	CancelReason    *string    `json:"cancel_reason,omitempty"`
}

// DriverEvent is the role-scoped JSON payload delivered to drivers.
// Never contains rider_id, excluded_driver_ids, idempotency_key, or cancel_reason.
type DriverEvent struct {
	Type            string     `json:"type"`
	TripID          uuid.UUID  `json:"trip_id"`
	TripVersion     int32      `json:"trip_version"`
	Status          string     `json:"status"`
	OccurredAt      time.Time  `json:"occurred_at"`
	PickupLat       float64    `json:"pickup_lat"`
	PickupLng       float64    `json:"pickup_lng"`
	DropoffLat      *float64   `json:"dropoff_lat,omitempty"`
	DropoffLng      *float64   `json:"dropoff_lng,omitempty"`
	PickupDistanceM *int       `json:"pickup_distance_m,omitempty"`
	OfferExpiresAt  *time.Time `json:"offer_expires_at,omitempty"`
}

// HubSender abstracts non-blocking WebSocket delivery for the dispatcher and tests.
type HubSender interface {
	Send(key ws.UserKey, payload []byte) (hasLive bool, allEnqueued bool)
}

// Store abstracts PostgreSQL access for the outbox dispatcher.
type Store interface {
	ListUndispatched(ctx context.Context, limit int) ([]EventRow, error)
	MarkDispatched(ctx context.Context, eventID int64) (bool, error)
}

// BatchMarker is an optional Store extension that marks multiple outbox events in one SQL round-trip.
type BatchMarker interface {
	MarkDispatchedBatch(ctx context.Context, eventIDs []int64) (int64, error)
}

// PostgresStore reads and marks trip_events in PostgreSQL with parameterized SQL and bounded timeouts.
type PostgresStore struct {
	pool             *pgxpool.Pool
	timeout          time.Duration
	acquireTimeout   time.Duration
	onAcquireTimeout func()
}

// NewPostgresStore constructs a PostgresStore.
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

// CountUndispatched returns the current number of undispatched trip_events rows.
func (s *PostgresStore) CountUndispatched(ctx context.Context) (int, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var count int
	if err := conn.QueryRow(qctx, `SELECT COUNT(*) FROM trip_events WHERE dispatched_at IS NULL`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count undispatched trip_events: %w", err)
	}
	return count, nil
}

// ListUndispatched returns up to limit undispatched trip_events joined with trips metadata,
// ordered by created_at ASC, id ASC.
func (s *PostgresStore) ListUndispatched(ctx context.Context, limit int) ([]EventRow, error) {
	if limit <= 0 {
		limit = defaultBatchSize
	}
	conn, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT e.id, e.trip_id, e.trip_version, e.to_status, e.reason, e.created_at, e.payload,
		       t.rider_id, t.driver_id, t.pickup_lat, t.pickup_lon, t.dropoff_lat, t.dropoff_lon,
		       t.pickup_distance_m, t.offer_expires_at, t.cancel_reason
		FROM trip_events e
		JOIN trips t ON t.id = e.trip_id
		WHERE e.dispatched_at IS NULL
		ORDER BY e.created_at ASC, e.id ASC
		LIMIT $1
	`
	rows, err := conn.Query(qctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("list undispatched trip_events: %w", err)
	}
	defer rows.Close()

	var out []EventRow
	for rows.Next() {
		var r EventRow
		if err := rows.Scan(
			&r.ID,
			&r.TripID,
			&r.TripVersion,
			&r.ToStatus,
			&r.Reason,
			&r.CreatedAt,
			&r.Payload,
			&r.RiderID,
			&r.TripDriverID,
			&r.PickupLat,
			&r.PickupLng,
			&r.DropoffLat,
			&r.DropoffLng,
			&r.PickupDistanceM,
			&r.OfferExpiresAt,
			&r.CancelReason,
		); err != nil {
			return nil, fmt.Errorf("scan undispatched trip_event: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate undispatched trip_events: %w", err)
	}
	return out, nil
}

// MarkDispatched sets dispatched_at = NOW() only if the event has not already been dispatched.
func (s *PostgresStore) MarkDispatched(ctx context.Context, eventID int64) (bool, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		UPDATE trip_events
		SET dispatched_at = NOW()
		WHERE id = $1
		  AND dispatched_at IS NULL
	`
	tag, err := conn.Exec(qctx, query, eventID)
	if err != nil {
		return false, fmt.Errorf("mark trip_event %d dispatched: %w", eventID, err)
	}
	return tag.RowsAffected() > 0, nil
}

// MarkDispatchedBatch marks all given undispatched event IDs as dispatched in a single SQL statement.
func (s *PostgresStore) MarkDispatchedBatch(ctx context.Context, eventIDs []int64) (int64, error) {
	if len(eventIDs) == 0 {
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
		UPDATE trip_events
		SET dispatched_at = NOW()
		WHERE id = ANY($1::bigint[])
		  AND dispatched_at IS NULL
	`
	tag, err := conn.Exec(qctx, query, eventIDs)
	if err != nil {
		return 0, fmt.Errorf("mark trip_events batch dispatched: %w", err)
	}
	return tag.RowsAffected(), nil
}

// Dispatcher polls undispatched trip_events and pushes role-scoped frames to the Hub.
type Dispatcher struct {
	store        Store
	hub          HubSender
	logger       *slog.Logger
	metrics      *metrics.Metrics
	batchSize    int
	pollInterval time.Duration
}

// SetMetrics attaches Prometheus metrics to the dispatcher.
func (d *Dispatcher) SetMetrics(m *metrics.Metrics) {
	d.metrics = m
}

// NewDispatcher constructs an outbox Dispatcher.
func NewDispatcher(store Store, hub HubSender, logger *slog.Logger, batchSize int, pollInterval time.Duration) *Dispatcher {
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Dispatcher{
		store:        store,
		hub:          hub,
		logger:       logger,
		batchSize:    batchSize,
		pollInterval: pollInterval,
	}
}

// Run polls every pollInterval until ctx is cancelled, draining full batches continuously.
func (d *Dispatcher) Run(ctx context.Context) {
	ticker := time.NewTicker(d.pollInterval)
	defer ticker.Stop()

	const maxConsecutiveBatches = 20

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for i := 0; i < maxConsecutiveBatches; i++ {
				if ctx.Err() != nil {
					return
				}
				tickCtx, cancel := context.WithTimeout(ctx, defaultTickTimeout)
				marked, err := d.DispatchOnce(tickCtx)
				cancel()
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					d.logger.Warn("outbox dispatch tick failed", "error", err)
					break
				}
				if marked > 0 {
					d.logger.Debug("outbox dispatch tick completed", "marked", marked)
				}
				if marked < d.batchSize {
					break
				}
			}
		}
	}
}

// DispatchOnce reads one batch of undispatched trip_events, delivers to live recipients,
// and marks dispatched_at under Option C (when all live recipients were enqueued or none are live).
func (d *Dispatcher) DispatchOnce(ctx context.Context) (int, error) {
	events, err := d.store.ListUndispatched(ctx, d.batchSize)
	if err != nil {
		d.metrics.IncOutboxDispatch("error")
		return 0, err
	}
	if d.metrics != nil {
		if len(events) < d.batchSize {
			d.metrics.SetOutboxPending(len(events))
		} else if counter, ok := d.store.(interface {
			CountUndispatched(context.Context) (int, error)
		}); ok {
			if pending, cerr := counter.CountUndispatched(ctx); cerr == nil {
				d.metrics.SetOutboxPending(pending)
			}
		} else {
			d.metrics.SetOutboxPending(len(events))
		}
	}

	type pendingMark struct {
		id        int64
		tripID    uuid.UUID
		createdAt time.Time
		hadLive   bool
	}
	toMark := make([]pendingMark, 0, len(events))

	for _, ev := range events {
		snap := parseEventPayload(ev.Payload)
		driverID := resolveDriverRecipientFromPayload(ev, snap)

		riderPayload, err := json.Marshal(buildRiderEvent(ev, snap, driverID))
		if err != nil {
			d.metrics.IncOutboxDispatch("error")
			d.logger.Error("marshal rider trip.event failed", "event_id", ev.ID, "trip_id", ev.TripID.String(), "error", err)
			continue
		}

		riderLive, riderOK := d.hub.Send(ws.UserKey{Role: auth.RoleRider, ID: ev.RiderID}, riderPayload)

		driverLive, driverOK := false, true
		if driverID != nil {
			driverPayload, err := json.Marshal(buildDriverEvent(ev, snap))
			if err != nil {
				d.metrics.IncOutboxDispatch("error")
				d.logger.Error("marshal driver trip.event failed", "event_id", ev.ID, "trip_id", ev.TripID.String(), "error", err)
				continue
			}
			driverLive, driverOK = d.hub.Send(ws.UserKey{Role: auth.RoleDriver, ID: *driverID}, driverPayload)
		}

		// Option C: mark dispatched when all live recipients were enqueued, or when no recipient is live.
		// If a live recipient failed enqueue (buffer full -> socket closed with 1013), leave undispatched
		// for this tick so the next tick sees the closed socket removed and marks it without blocking.
		shouldMark := (!riderLive && !driverLive) || ((!riderLive || riderOK) && (!driverLive || driverOK))
		if !shouldMark {
			continue
		}

		toMark = append(toMark, pendingMark{
			id:        ev.ID,
			tripID:    ev.TripID,
			createdAt: ev.CreatedAt,
			hadLive:   riderLive || driverLive,
		})
	}

	if len(toMark) == 0 {
		return 0, nil
	}

	if bm, ok := d.store.(BatchMarker); ok {
		ids := make([]int64, len(toMark))
		for i, pm := range toMark {
			ids[i] = pm.id
		}
		affected, err := bm.MarkDispatchedBatch(ctx, ids)
		if err != nil {
			d.metrics.IncOutboxDispatch("error")
			d.logger.Warn("mark trip_events batch dispatched failed", "count", len(ids), "error", err)
			return 0, err
		}
		for _, pm := range toMark {
			d.metrics.IncOutboxDispatch("dispatched")
			if pm.hadLive {
				d.metrics.ObserveWSDispatchLag(time.Since(pm.createdAt))
			}
		}
		return int(affected), nil
	}

	marked := 0
	for _, pm := range toMark {
		ok, err := d.store.MarkDispatched(ctx, pm.id)
		if err != nil {
			d.metrics.IncOutboxDispatch("error")
			d.logger.Warn("mark trip_event dispatched failed", "event_id", pm.id, "trip_id", pm.tripID.String(), "error", err)
			continue
		}
		if ok {
			marked++
			d.metrics.IncOutboxDispatch("dispatched")
			if pm.hadLive {
				d.metrics.ObserveWSDispatchLag(time.Since(pm.createdAt))
			}
		}
	}

	return marked, nil
}

type eventPayloadSnapshot struct {
	DriverID         *string    `json:"driver_id"`
	DeclinedDriverID *string    `json:"declined_driver_id"`
	TimedOutDriverID *string    `json:"timed_out_driver_id"`
	ReleasedDriverID *string    `json:"released_driver_id"`
	PickupDistanceM  *int       `json:"pickup_distance_m"`
	OfferExpiresAt   *time.Time `json:"offer_expires_at"`
}

func parseEventPayload(raw json.RawMessage) eventPayloadSnapshot {
	var p eventPayloadSnapshot
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &p)
	}
	return p
}

// ResolveDriverRecipient returns the driver UUID that should receive ev.
// For decline, timeout, and cancel events where trips.driver_id may be cleared (or reassigned),
// it falls back to payload.declined_driver_id, payload.timed_out_driver_id, or payload.released_driver_id.
func ResolveDriverRecipient(ev EventRow) *uuid.UUID {
	return resolveDriverRecipientFromPayload(ev, parseEventPayload(ev.Payload))
}

func resolveDriverRecipientFromPayload(ev EventRow, p eventPayloadSnapshot) *uuid.UUID {
	for _, candidate := range []*string{p.DeclinedDriverID, p.TimedOutDriverID, p.ReleasedDriverID} {
		if id := parseUUIDPtr(candidate); id != nil {
			return id
		}
	}
	if id := parseUUIDPtr(p.DriverID); id != nil {
		return id
	}
	return ev.TripDriverID
}

func parseUUIDPtr(s *string) *uuid.UUID {
	if s == nil || *s == "" {
		return nil
	}
	id, err := uuid.Parse(*s)
	if err != nil || id == uuid.Nil {
		return nil
	}
	return &id
}

func buildRiderEvent(ev EventRow, snap eventPayloadSnapshot, driverID *uuid.UUID) RiderEvent {
	dist := ev.PickupDistanceM
	if snap.PickupDistanceM != nil {
		dist = snap.PickupDistanceM
	}
	out := RiderEvent{
		Type:            "trip.event",
		TripID:          ev.TripID,
		TripVersion:     ev.TripVersion,
		Status:          ev.ToStatus,
		OccurredAt:      ev.CreatedAt.UTC(),
		DriverID:        driverID,
		PickupDistanceM: dist,
	}
	if ev.ToStatus == "MATCHED" {
		if snap.OfferExpiresAt != nil {
			t := snap.OfferExpiresAt.UTC()
			out.OfferExpiresAt = &t
		} else {
			out.OfferExpiresAt = ev.OfferExpiresAt
		}
	}
	if ev.ToStatus == "CANCELLED" {
		if ev.Reason != nil {
			out.CancelReason = ev.Reason
		} else {
			out.CancelReason = ev.CancelReason
		}
	}
	return out
}

func buildDriverEvent(ev EventRow, snap eventPayloadSnapshot) DriverEvent {
	dist := ev.PickupDistanceM
	if snap.PickupDistanceM != nil {
		dist = snap.PickupDistanceM
	}
	out := DriverEvent{
		Type:            "trip.event",
		TripID:          ev.TripID,
		TripVersion:     ev.TripVersion,
		Status:          ev.ToStatus,
		OccurredAt:      ev.CreatedAt.UTC(),
		PickupLat:       ev.PickupLat,
		PickupLng:       ev.PickupLng,
		DropoffLat:      ev.DropoffLat,
		DropoffLng:      ev.DropoffLng,
		PickupDistanceM: dist,
	}
	if ev.ToStatus == "MATCHED" {
		if snap.OfferExpiresAt != nil {
			t := snap.OfferExpiresAt.UTC()
			out.OfferExpiresAt = &t
		} else {
			out.OfferExpiresAt = ev.OfferExpiresAt
		}
	}
	return out
}
