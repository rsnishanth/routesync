-- RouteSync v1 initial schema (matches docs/architecture.md Section 3.3)

CREATE TABLE riders (
    id          UUID PRIMARY KEY,
    full_name   TEXT NOT NULL,
    email       TEXT NOT NULL UNIQUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE drivers (
    id                  UUID PRIMARY KEY,
    full_name           TEXT NOT NULL,
    vehicle_plate       TEXT NOT NULL UNIQUE,
    availability_status TEXT NOT NULL DEFAULT 'OFFLINE'
                        CHECK (availability_status IN ('OFFLINE', 'AVAILABLE', 'ON_TRIP')),
    active_trip_id      UUID NULL,
    last_seen_at        TIMESTAMPTZ NULL,
    version             BIGINT NOT NULL DEFAULT 1,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_driver_active_trip_consistency CHECK (
        (availability_status = 'ON_TRIP' AND active_trip_id IS NOT NULL) OR
        (availability_status <> 'ON_TRIP' AND active_trip_id IS NULL)
    )
);

CREATE TABLE trips (
    id                  UUID PRIMARY KEY,
    rider_id            UUID NOT NULL REFERENCES riders(id),
    driver_id           UUID NULL REFERENCES drivers(id),
    status              TEXT NOT NULL CHECK (status IN (
                            'REQUESTED',
                            'MATCHED',
                            'ACCEPTED',
                            'IN_PROGRESS',
                            'COMPLETED',
                            'CANCELLED',
                            'NO_DRIVER_FOUND'
                        )),
    pickup_lat          DOUBLE PRECISION NOT NULL CHECK (pickup_lat BETWEEN -90 AND 90),
    pickup_lon          DOUBLE PRECISION NOT NULL CHECK (pickup_lon BETWEEN -180 AND 180),
    dropoff_lat         DOUBLE PRECISION NULL CHECK (dropoff_lat BETWEEN -90 AND 90),
    dropoff_lon         DOUBLE PRECISION NULL CHECK (dropoff_lon BETWEEN -180 AND 180),
    pickup_distance_m   INTEGER NULL CHECK (pickup_distance_m >= 0),
    idempotency_key     TEXT NOT NULL,
    match_attempts      SMALLINT NOT NULL DEFAULT 0 CHECK (match_attempts >= 0),
    excluded_driver_ids UUID[] NOT NULL DEFAULT '{}',
    offer_expires_at    TIMESTAMPTZ NULL,
    cancelled_by        TEXT NULL CHECK (cancelled_by IN ('RIDER', 'SYSTEM')),
    cancel_reason       TEXT NULL,
    version             INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    requested_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    matched_at          TIMESTAMPTZ NULL,
    accepted_at         TIMESTAMPTZ NULL,
    started_at          TIMESTAMPTZ NULL,
    completed_at        TIMESTAMPTZ NULL,
    cancelled_at        TIMESTAMPTZ NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_trips_rider_idempotency UNIQUE (rider_id, idempotency_key),
    CONSTRAINT chk_trip_driver_presence CHECK (
        (status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS', 'COMPLETED') AND driver_id IS NOT NULL) OR
        (status IN ('REQUESTED', 'NO_DRIVER_FOUND') AND driver_id IS NULL) OR
        (status = 'CANCELLED')
    ),
    CONSTRAINT chk_trip_offer_expiry CHECK (
        (status = 'MATCHED' AND offer_expires_at IS NOT NULL) OR
        (status <> 'MATCHED' AND offer_expires_at IS NULL)
    ),
    CONSTRAINT chk_trip_cancelled_by CHECK (
        (status = 'CANCELLED' AND cancelled_by IS NOT NULL) OR
        (status <> 'CANCELLED' AND cancelled_by IS NULL)
    )
);

-- Deferrable FK allows atomic single-tx driver claim + trip creation
ALTER TABLE drivers
    ADD CONSTRAINT fk_drivers_active_trip
    FOREIGN KEY (active_trip_id) REFERENCES trips(id)
    DEFERRABLE INITIALLY DEFERRED;

-- HARD INVARIANT: A driver can be on at most ONE active trip at a time.
CREATE UNIQUE INDEX uq_trips_active_driver
    ON trips (driver_id)
    WHERE status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS');

-- HARD INVARIANT: A rider can be on at most ONE active trip at a time.
CREATE UNIQUE INDEX uq_trips_active_rider
    ON trips (rider_id)
    WHERE status IN ('REQUESTED', 'MATCHED', 'ACCEPTED', 'IN_PROGRESS');

-- Operational & query indexes
CREATE INDEX idx_drivers_on_trip
    ON drivers (id)
    WHERE availability_status = 'ON_TRIP';

CREATE INDEX idx_drivers_available
    ON drivers (id)
    WHERE availability_status = 'AVAILABLE';

CREATE INDEX idx_trips_offer_expiry
    ON trips (offer_expires_at)
    WHERE status = 'MATCHED';

CREATE INDEX idx_trips_requested_reaper
    ON trips (requested_at)
    WHERE status = 'REQUESTED';

CREATE INDEX idx_trips_rider_history
    ON trips (rider_id, requested_at DESC);

CREATE INDEX idx_trips_driver_history
    ON trips (driver_id, requested_at DESC)
    WHERE driver_id IS NOT NULL;

-- Stored HTTP responses for POST /v1/trips idempotency
CREATE TABLE idempotency_keys (
    rider_id        UUID NOT NULL REFERENCES riders(id),
    idempotency_key TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    trip_id         UUID NULL REFERENCES trips(id),
    response_status INTEGER NOT NULL,
    response_body   JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (rider_id, idempotency_key)
);

CREATE INDEX idx_idempotency_keys_expires_at
    ON idempotency_keys (expires_at);

-- Immutable transition audit log + v1 transactional outbox
CREATE TABLE trip_events (
    id             BIGSERIAL PRIMARY KEY,
    trip_id        UUID NOT NULL REFERENCES trips(id),
    trip_version   INTEGER NOT NULL,
    from_status    TEXT NULL,
    to_status      TEXT NOT NULL,
    actor_type     TEXT NOT NULL CHECK (actor_type IN ('RIDER', 'DRIVER', 'SYSTEM')),
    actor_id       UUID NULL,
    reason         TEXT NULL,
    payload        JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dispatched_at  TIMESTAMPTZ NULL,

    CONSTRAINT uq_trip_events_version UNIQUE (trip_id, trip_version)
);

CREATE INDEX idx_trip_events_undispatched
    ON trip_events (id)
    WHERE dispatched_at IS NULL;
