# RouteSync — System Architecture

> **Status:** Final v1.0 Design (Architecture Documentation Only — No Application Code)  
> **Stack:** Go + Gin · Redis 7+ · PostgreSQL 16+ · Docker Compose  
> **Scope:** Single-instance v1 with explicit horizontal scaling path to multi-instance v2  
> **Companion docs:** [decisions.md](file:///c:/dev/golang/RouteSync/docs/decisions.md) · [open-questions.md](file:///c:/dev/golang/RouteSync/docs/open-questions.md)

## Table of Contents

1. [Requirements Analysis](#1-requirements-analysis)
2. [Proposed Architecture](#2-proposed-architecture)
3. [Data Model](#3-data-model)
4. [Matching Algorithm & Offer State Machine](#4-matching-algorithm--offer-state-machine)
5. [Driver Location Ingestion & Stale-Driver Eviction](#5-driver-location-ingestion--stale-driver-eviction)
6. [Trip Lifecycle & State Machine](#6-trip-lifecycle--state-machine)
7. [WebSocket Layer](#7-websocket-layer)
8. [Failure Modes & User Experience](#8-failure-modes--user-experience)
9. [Verification Plan](#9-verification-plan)
10. [Phased Build Plan](#10-phased-build-plan)
11. [Idempotency (`Idempotency-Key`)](#11-idempotency-idempotency-key)
12. [Timeouts & Context Propagation](#12-timeouts--context-propagation)
13. [Stale-Driver Reconciliation](#13-stale-driver-reconciliation)
14. [Redis Epoch & Geo Index Rebuild](#14-redis-epoch--geo-index-rebuild)
15. [Per-Driver Location Rate Limiting](#15-per-driver-location-rate-limiting)
16. [Graceful Shutdown](#16-graceful-shutdown)
17. [Structured Logging & Prometheus Metrics](#17-structured-logging--prometheus-metrics)
18. [API, Access Policy & Canonical Error Codes](#18-api-access-policy--canonical-error-codes)

---

## 1. Requirements Analysis

### 1.1 Functional & Non-Functional Requirements

| Category | Requirement |
| :--- | :--- |
| Functional | Rider requests a ride from a pickup coordinate `(lat, lon)`. |
| Functional | System finds the nearest available drivers (straight-line / haversine via Redis `GEOSEARCH`, `5 km` then `10 km`) and sends an offer requiring explicit driver acceptance (30 s timeout). |
| Functional | A driver can be on **at most one active trip** at any moment. |
| Functional | A rider can be on **at most one active trip** at any moment. |
| Functional | Drivers toggle `AVAILABLE`/`OFFLINE` explicitly and send continuous batched location updates (`PUT /v1/drivers/location`, every 1–3 s). |
| Functional | Riders and drivers receive live trip status updates over WebSocket authenticated via single-use ticket. |
| Non-Functional | Sustain **1,000 driver location updates/sec**. |
| Non-Functional | Steady-state match latency **p95 < 100 ms** at **~150 match req/s**, **1,000 location updates/s**, and **500 concurrent WebSockets**. |
| Non-Functional | **500 concurrent WebSocket connections**. |
| Non-Functional | **Zero double-bookings** under **5,000 simulated concurrent match requests** (latency reported, not gated). |
| Constraint | Go backend using the **Gin** framework; local infra via **Docker Compose** with explicit CPU & memory limits on every container. |
| Constraint | Single service instance in v1; clear, non-breaking path to horizontal scaling. |

### 1.2 Hardest Correctness & Performance Problems

1. **Driver double-booking under high contention (Correctness — Design-Defining)**  
   Multiple riders concurrently requesting rides in the same area will see the *exact same* nearest driver IDs from the spatial index. Without an atomic claim mechanism backed by the source of truth, two requests can read "driver D1 is available" and both assign D1. Retries, process crashes between committing to the DB and updating the cache, and future multi-instance deployments compound this race.
2. **Split-brain between hot spatial state and authoritative trip state (Correctness — Design-Defining)**  
   Driver coordinates live in Redis for speed; trip assignments live in PostgreSQL for durability. Those two systems cannot participate in a single distributed transaction (2PC is slow and fragile). A driver assigned in Postgres can temporarily still appear in Redis's `drivers:geo` index, or a driver sending GPS updates mid-trip can accidentally re-insert themselves into the available pool.
3. **High-churn location writes vs. transactional matching (Performance — Design-Defining)**  
   Writing 1,000 GPS pings/sec synchronously to PostgreSQL creates heavy WAL churn, dead tuples, autovacuum pressure, and connection contention on the exact database executing latency-sensitive match transactions. Hot location writes must be isolated from PostgreSQL.
4. **Tail-latency collapse under match contention (Performance — Design-Defining)**  
   If 5,000 concurrent match requests wait on pessimistic row locks (`SELECT ... FOR UPDATE` without `SKIP LOCKED`) for the same few nearby drivers, requests serialize head-of-line, exhaust the database connection pool, and push p95 latency from milliseconds to seconds.
5. **Stale & out-of-order driver locations (Correctness)**  
   Mobile networks drop and reorder packets; drivers abruptly lose signal or kill their app. Assigning a driver whose last ping arrived minutes ago produces phantom matches. Client clocks cannot be trusted for freshness checks.
6. **Reliable real-time delivery & reconnect consistency (Correctness)**  
   A process crash between committing a trip state change and writing to a WebSocket silently orphans the UI. Slow clients can stall shared broadcast loops if writes are synchronous or buffers are unbounded.
7. **Idempotency on client retries (Correctness)**  
   If a rider's `POST /v1/trips` times out after the server already matched a driver (or returned `409 NO_DRIVER_FOUND`), a blind retry with the same `Idempotency-Key` must return the exact same stored response without creating a second trip.

### 1.3 Which Problems Decide the Design

The first four problems — **(1) atomic double-booking prevention**, **(2) Redis/Postgres consistency**, **(3) isolating 1,000/s location writes from Postgres**, and **(4) non-blocking contention handling** — dictate the entire architecture:

- **PostgreSQL is the sole authority** for driver availability and trip assignment, enforced by a **partial unique index** (correctness cannot be bypassed by crashes, races, or extra service instances).
- **Redis is strictly an advisory spatial index and hot telemetry cache** ("Redis suggests, PostgreSQL decides"), guarded by a `routesync:epoch` sentinel key.
- **Single-round-trip `FOR UPDATE SKIP LOCKED` claiming** eliminates head-of-line lock blocking and deadlocks during contention.
- **Driver locations live in Redis only** (no GPS history persisted in v1) and update through a Lua script that never changes driver status or leaks `ON_TRIP` drivers into `drivers:geo`.
- **Transactional outbox (`trip_events.dispatched_at`)** guarantees trip state updates survive crashes between DB commit and WebSocket delivery without adding Kafka or RabbitMQ.

### 1.4 Resolved Target Envelope

Both historical tensions from initial requirements analysis are resolved:

| Area | Final v1 Target |
| :--- | :--- |
| **Latency vs. 5,000-request burst** | **Two separate tests:** (1) Steady-state SLA of **p95 < 100 ms** at **~150 match req/s**, **1,000 location updates/s**, and **500 WebSockets**; (2) Correctness stress test of **5,000 concurrent match requests** with **zero double-bookings** (latency is reported, not gated). Under DB pool saturation or queue overflow, load shedding returns `503 Service Unavailable`; accepted assignments are never silently dropped. |
| **1,000 loc/s vs. 500 WebSockets** | **HTTP `PUT /v1/drivers/location`, batched by the client every 1–3 s**, is the primary ingestion path and scales independently of the 500 WebSocket limit. WebSocket `location.update` uplink is optional and not required for targets. |

> **Note on performance claims:** This document defines *target budgets* and *how they will be measured* (Section 9). No target number is claimed as achieved until benchmarked under the pinned Docker Compose test harness.

---

## 2. Proposed Architecture

The design keeps the v1 footprint intentionally minimal: **one Go/Gin service binary**, **PostgreSQL**, and **Redis** running via Docker Compose with explicit CPU and memory limits on every container. No message broker (Kafka/RabbitMQ), no distributed lock manager (etcd/ZooKeeper), and no separate spatial database (PostGIS) are needed for v1.

### 2.1 High-Level Component Diagram

```mermaid
flowchart TB
    subgraph Clients["Clients"]
        Rider["Rider App (HTTP + WS)"]
        Driver["Driver App (HTTP + WS)"]
    end

    subgraph GoService["RouteSync Service (Go + Gin, v1 Single Instance)"]
        Auth["Auth Middleware (HMAC 15m Token + WS Ticket)"]
        RateLimit["Per-Driver Rate Limiter"]
        API["REST API Layer (Gin + Load Shedding)"]
        WSGateway["WebSocket Gateway & Hub"]
        Ingestor["Location Ingestor (Bounded Queue + Batcher)"]
        Matcher["Matching Engine (5 km -> 10 km)"]
        TripSvc["Trip & Offer Lifecycle Service"]
        Outbox["Outbox Dispatcher (Poller)"]
        Reapers["Background Workers (Stale Reconciler, Offer Timeout 30 s, Epoch Rebuild)"]
        Obs["Structured Logs + /metrics + /healthz + /readyz"]
    end

    subgraph Storage["Data Tier (Docker Compose, CPU/RAM Limits)"]
        Redis[("Redis 7+ (GEO, Heartbeats, Hot Pos, WS Tickets, Epoch)")]
        PG[("PostgreSQL 16+ (Source of Truth + Idempotency + Outbox)")]
    end

    Rider -->|"POST /v1/trips, POST /v1/ws/ticket, cancel"| Auth
    Driver -->|"PUT /v1/drivers/location (batched), accept/decline/start/complete"| Auth
    Auth --> RateLimit
    Auth --> API
    RateLimit --> Ingestor
    Rider <-->|"GET /v1/ws?ticket=... (status + throttled driver loc)"| WSGateway
    Driver <-->|"GET /v1/ws?ticket=... (offers, status, optional loc)"| WSGateway

    API --> Matcher
    API --> TripSvc
    WSGateway -->|"optional location.update"| Ingestor

    Ingestor -->|"Pipelined Lua (epoch check + HSET/ZADD/GEOADD)"| Redis
    Ingestor -->|"If ON_TRIP, throttled 1 Hz push"| WSGateway

    Matcher -->|"1. GEOSEARCH + heartbeat filter (Lua)"| Redis
    Matcher -->|"2. Atomic SKIP LOCKED claim tx + idempotency"| PG
    Matcher -->|"3. Best-effort ZREM + HSET ON_TRIP"| Redis

    TripSvc -->|"Atomic state transition + trip_events"| PG
    TripSvc -->|"Best-effort status sync (on release/offline)"| Redis

    Outbox -->|"Poll undispatched trip_events (50 ms)"| PG
    Outbox -->|"Publish event by rider_id / driver_id"| WSGateway

    Reapers -->|"Stale sweep (5 s) + epoch check/rebuild"| Redis
    Reapers -->|"Offer timeout (30 s) + mark stale AVAILABLE drivers OFFLINE"| PG

    Obs --> Redis
    Obs --> PG
```

### 2.2 Component Responsibilities & Communication

| Component | Responsibility | Talks To |
| :--- | :--- | :--- |
| **Auth Middleware** | Verifies short-lived HMAC-signed bearer tokens (15 min expiry, role-scoped) via `TokenVerifier` interface (swappable for JWT). Issues and atomically consumes single-use WS tickets (`POST /v1/ws/ticket` → `GETDEL`). | Redis (tickets) |
| **Per-Driver Rate Limiter** | Enforces per-`driver_id` token bucket on `PUT /v1/drivers/location` so runaway clients cannot flood Redis or the ingest queue. | Ingestor |
| **REST API Layer (Gin)** | Validation, `Idempotency-Key` handling, request-scoped context deadlines, load shedding (`503` on pool saturation or queue depth threshold), HTTP status mapping. All **state mutations** go through REST. | Matcher, TripSvc, Auth |
| **WebSocket Gateway & Hub** | Single-use ticket handshake, RFC 6455 Ping/Pong heartbeats, per-client bounded send queues with priority dropping, O(1) routing by `(role, user_id)`, graceful close frames on shutdown. | Outbox, Ingestor, Clients |
| **Location Ingestor** | Validates batched coordinates/timestamps, coalesces duplicates per driver in a bounded channel, flushes pipelined Lua scripts with `routesync:epoch` verification, forwards `ON_TRIP` locations to the rider's WS (throttled ≤ 1 Hz). | Redis, WS Hub, Reapers (epoch rebuild trigger) |
| **Matching Engine** | Queries Redis for nearest fresh `AVAILABLE` candidates (`5 km`, then `10 km`), executes the single atomic Postgres claim tx + `idempotency_keys` insert, updates Redis `ON_TRIP` best-effort, triggers offer timer semantics via `offer_expires_at`. | Redis, PostgreSQL |
| **Trip & Offer Lifecycle Service** | Enforces allowed state transitions via SQL `WHERE` clauses, optimistic version checks, atomic driver release on `COMPLETED`/`CANCELLED`/decline/timeout, appends `trip_events`. | PostgreSQL, Redis |
| **Outbox Dispatcher** | Polls `trip_events WHERE dispatched_at IS NULL` in small batches (50 ms tick + post-commit nudge channel), pushes events to WS Hub, marks `dispatched_at = NOW()`. | PostgreSQL, WS Hub |
| **Background Workers** | **(1) Stale-Driver Reconciler** (10 s): removes expired heartbeats from Redis and marks stale `AVAILABLE` drivers `OFFLINE` in PG so both stores cannot drift. **(2) Offer Timeout Reaper** (5 s): transitions `MATCHED` trips past `offer_expires_at` (30 s) back to `REQUESTED` and re-matches (or `NO_DRIVER_FOUND`). **(3) Epoch Rebuild Coordinator**: triggered on missing/changed `routesync:epoch`; clears untrusted geo data, re-hydrates `ON_TRIP` guards from PG, and rebuilds `drivers:geo` from fresh pings only. | Redis, PostgreSQL, Matcher |

### 2.3 Horizontal Scaling Path (v1 → v2 → v3)

Because **zero correctness state lives in Go process memory**, moving beyond a single instance requires **no changes** to the PostgreSQL schema, matching algorithm, trip state machine, or REST API.

| Dimension | v1 (Single Instance) | v2 (Horizontal Scale: N Instances) | v3 (Hyper-Scale / Multi-Region) |
| :--- | :--- | :--- | :--- |
| **Compute** | 1 Go/Gin container | N stateless Go/Gin containers behind L4/L7 LB (no sticky sessions required) | Regional clusters per metro |
| **WebSocket Fan-Out** | Outbox dispatcher pushes directly to local `Hub` | Outbox dispatcher publishes to **Redis Pub/Sub**; each Go instance subscribes only for its connected users | Dedicated pub/sub tier / sharded gateway fleet |
| **Outbox Polling** | Single poller on `trip_events` | Multiple pollers using `FOR UPDATE SKIP LOCKED` on `trip_events WHERE dispatched_at IS NULL` | CDC (Debezium) → Kafka/NATS JetStream if multiple downstream consumers emerge |
| **Matching Contention** | Single PG primary, `SKIP LOCKED` | Same PG primary + PgBouncer (transaction pooling) if connection count grows | Partition by city/cell; dedicated dispatch shards |
| **Redis Spatial Index** | Single Redis node; cross-key Lua script | Redis Sentinel (HA) or Redis Cluster with **geohash/H3 cell hash tags** (e.g., `{cell:89283082}:geo`) OR pipelined `GEOSEARCH` + `ZMSCORE` | Per-city Redis shards |
| **Background Reapers** | Plain ticker loops | Guarded by Postgres **advisory locks** (`pg_try_advisory_lock`) or `SKIP LOCKED` batches | Dedicated worker deployment |
| **Rate Limiting & Epoch** | In-memory bucket + local `expected_epoch` | Edge LB / Redis sliding window + Redis-coordinated epoch key | Regional rate-limit tier |

---

## 3. Data Model

### 3.1 Storage Split: Redis vs. PostgreSQL

| Data | Store | Rationale |
| :--- | :--- | :--- |
| Last known driver position `(lat, lon, heading, speed)` | **Redis only** | 1,000 writes/sec of ephemeral telemetry; GPS history is **not persisted in v1** and coordinates are not written to PostgreSQL. |
| Spatial index of `AVAILABLE` drivers | **Redis (`GEO`)** | Sub-millisecond haversine radius search (`GEOSEARCH`) without PostGIS GiST index bloat. |
| Driver freshness heartbeats | **Redis (`ZSET`)** | Fast range scans (`ZRANGEBYSCORE`) by server ingestion timestamp (`drivers:seen`). |
| Driver admission & busy guards | **Redis (`SET`)** | `drivers:available` and `drivers:on_trip` guard `drivers:geo` writes and matching candidates (no `driver:{id}` hash in Phase 4). |
| Single-use WebSocket handshake tickets | **Redis (`String` + `EX`)** | Atomic one-time consumption (`GETDEL`) with automatic 30 s expiry. |
| `routesync:epoch` sentinel | **Redis (`String`)** | Detects missing or changed Redis state on every location write. |
| Driver master record & authoritative `availability_status` | **PostgreSQL** | Participates in the same ACID transaction as trip assignment/release and stale reconciliation. |
| Trips, offer expiry, lifecycle timestamps | **PostgreSQL** | Durable system of record; partial unique indexes mathematically prevent double-booking. |
| `idempotency_keys` (stored HTTP responses) | **PostgreSQL** | Atomic commit alongside `trips` guarantees exact response replay (including `409 NO_DRIVER_FOUND`). |
| `trip_events` (audit log + outbox) | **PostgreSQL** | Atomic commit with state transitions; enables replay, debugging, and crash-safe WS delivery. |

**Why reject PostgreSQL/PostGIS for hot locations?**  
Updating 1,000 rows/sec in a GiST-indexed table creates constant page splits, dead tuples, WAL amplification, and lock interference with matching transactions — all unnecessary when Redis GEO handles 10× that load in ~2.5 MB of RAM for 5,000 drivers.

### 3.2 Redis Data Structures

Estimated memory for **5,000 active drivers**: ~**2.5 MB** raw (well under 15 MB including Redis allocator overhead).

| Key | Type | Fields / Score / Member | Purpose |
| :--- | :--- | :--- | :--- |
| `drivers:geo` | Sorted Set (GEO) | Member: `driver_id`; Score: geohash `(lon, lat)` | Contains only online `AVAILABLE` (and non-`ON_TRIP`) drivers with fresh pings since current epoch. Queried by `GEOSEARCH`. |
| `drivers:seen` | Sorted Set | Member: `driver_id`; Score: `server_now_ms` (Unix ms) | Freshness tracking for online drivers using server clock (immune to phone clock skew). |
| `drivers:available` | Set | Member: `driver_id` | Guard set of `AVAILABLE` drivers updated by `PUT /v1/drivers/:id/availability`; prevents `OFFLINE` drivers from entering `drivers:geo`. |
| `drivers:on_trip` | Set | Member: `driver_id` | Guard set of `ON_TRIP` drivers hydrated from PostgreSQL; prevents busy drivers from entering `drivers:geo`. |
| `drivers:last_ts` | Hash | Field: `driver_id`; Value: fixed-width UTC RFC 3339 nano string | Per-driver last-accepted device timestamp for exact out-of-order detection without IEEE-754 precision loss. |
| `ws:ticket:{ticket}` | String (`EX 30`) | JSON `{"role":"rider|driver","user_id":"uuid"}` | Single-use WS handshake ticket, consumed atomically via `GETDEL`. |
| `routesync:epoch` | String | UUIDv4 generated on cold start / rebuild | Fixed key name checked on every location write; missing or changed value triggers rebuild and `ON_TRIP` re-hydration. |

> **Why not Redis TTL (`EXPIRE`) for stale drivers?**  
> Redis cannot expire individual members of a Sorted Set / GEO index. Keyspace expiry notifications are unreliable fire-and-forget Pub/Sub that drop events on disconnect. A dedicated `drivers:seen` ZSET scanned by `ZRANGEBYSCORE` is deterministic, crash-safe, and atomic.

### 3.3 PostgreSQL Schema, Indexes & Constraints

```sql
-- Users (minimal v1 representation)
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
    active_trip_id      UUID NULL, -- FK added after trips table as DEFERRABLE
    last_seen_at        TIMESTAMPTZ NULL, -- heartbeat timestamp only (NO GPS coordinates in PG)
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
                            'MATCHED',          -- offer pending driver acceptance (30 s TTL)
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

-- Tiny partial index: only undispatched rows live here
CREATE INDEX idx_trip_events_undispatched
    ON trip_events (id)
    WHERE dispatched_at IS NULL;
```

```mermaid
erDiagram
    RIDERS ||--o{ TRIPS : "requests"
    RIDERS ||--o{ IDEMPOTENCY_KEYS : "owns"
    DRIVERS ||--o{ TRIPS : "assigned_to"
    DRIVERS ||--o| TRIPS : "active_trip_id"
    TRIPS ||--|{ TRIP_EVENTS : "emits"
    TRIPS ||--o| IDEMPOTENCY_KEYS : "cached_response"

    RIDERS {
        uuid id PK
        text full_name
        text email UK
    }
    DRIVERS {
        uuid id PK
        text availability_status
        uuid active_trip_id FK
        timestamptz last_seen_at
        bigint version
    }
    TRIPS {
        uuid id PK
        uuid rider_id FK
        uuid driver_id FK
        text status
        timestamptz offer_expires_at
        text idempotency_key
        int version
    }
    IDEMPOTENCY_KEYS {
        uuid rider_id PK
        text idempotency_key PK
        text request_hash
        int response_status
        jsonb response_body
    }
    TRIP_EVENTS {
        bigserial id PK
        uuid trip_id FK
        int trip_version
        text from_status
        text to_status
        timestamptz dispatched_at
    }
```

> **Note on combining audit log + outbox in `trip_events`:** Keeping `dispatched_at` on `trip_events` avoids maintaining a second table in v1. The partial index `WHERE dispatched_at IS NULL` stays tiny (typically 0–50 entries). If future requirements introduce high-volume retention pruning or multiple independent consumers, splitting out a dedicated `outbox_events` table is a trivial migration.

---

## 4. Matching Algorithm & Offer State Machine

### 4.1 Core Principle: *Redis Suggests, PostgreSQL Decides*

No matter how stale, inconsistent, or wiped Redis becomes, **PostgreSQL alone grants the assignment**.

```mermaid
sequenceDiagram
    participant Rider
    participant API as Gin API / Matcher
    participant Redis
    participant PG as PostgreSQL
    participant Outbox as Outbox Dispatcher
    participant WS as WS Hub
    participant Driver

    Rider->>API: POST /v1/trips (Idempotency-Key, pickup)
    API->>PG: Check idempotency_keys (rider_id, key)
    alt Stored response found
        PG-->>API: (status, body, request_hash)
        API-->>Rider: Replay exact stored HTTP response
    else New request
        loop One expansion (5 km -> 10 km)
            API->>Redis: Lua: GEOSEARCH + filter fresh heartbeats (COUNT 25)
            Redis-->>API: Ordered candidates [(driver_id, dist_m)...]
            API->>PG: Atomic CTE (SKIP LOCKED -> UPDATE driver -> INSERT trip MATCHED + trip_events + idempotency_keys)
            alt Driver claimed (offer created)
                PG-->>API: Trip row (MATCHED, D1, offer_expires_at=NOW+30s)
                API->>Redis: Post-commit: SADD drivers:on_trip D1; SREM drivers:available D1; ZREM drivers:geo D1
                API->>Outbox: Non-blocking nudge
                API-->>Rider: 201 Created (MATCHED, D1)
                Outbox->>WS: Push trip.state_changed to Rider & D1 (offer pending)
                WS-->>Driver: Offer notification (30 s countdown)
            else All candidates busy/locked
                Note over API,Redis: Best-effort cleanup of stale geo entries; expand 5 km -> 10 km
            end
        end
        alt No candidate claimed in 5 km or 10 km
            API->>PG: Tx: INSERT trip (NO_DRIVER_FOUND) + trip_events + idempotency_keys (409)
            API-->>Rider: 409 Conflict (NO_DRIVER_FOUND)
        end
    end
```

### 4.2 Offer State Machine (Within Matching & Dispatch)

When a driver is matched, the trip enters **`MATCHED`** (offer pending) with `offer_expires_at = NOW() + 30s`. While the offer is pending, the driver holds `ON_TRIP` status so **no second trip can be offered to that driver simultaneously**.

1. **Driver accepts (`POST /v1/trips/:id/accept`):** `MATCHED -> ACCEPTED` (SQL verifies `status = 'MATCHED'`, `driver_id = actor_id`, `offer_expires_at > NOW()`, and `version`). Clears `offer_expires_at`.
2. **Driver declines (`POST /v1/trips/:id/decline`):** `MATCHED -> REQUESTED`, appends `driver_id` to `excluded_driver_ids`, increments `match_attempts`, releases `driver_id` to `AVAILABLE`. Service immediately attempts the next candidate (`5 km`, then `10 km`, excluding `excluded_driver_ids`).
3. **Offer times out (30 s elapsed):** Background Offer Timeout Reaper scans `WHERE status = 'MATCHED' AND offer_expires_at <= NOW()`, transitions `MATCHED -> REQUESTED`, appends `driver_id` to `excluded_driver_ids`, increments `match_attempts`, marks the unresponsive driver **`OFFLINE`** in PG + Redis, and immediately attempts to match the next candidate.
4. **No next candidate remaining (or `match_attempts >= 3`):** Transitions `REQUESTED -> NO_DRIVER_FOUND`, appends `trip_events`, pushes update to rider over WebSocket.
5. **Rider cancels during offer (`POST /v1/trips/:id/cancel`):** Allowed only in `REQUESTED` or `MATCHED`. Releases driver back to `AVAILABLE` if `MATCHED`.

### 4.3 Step-by-Step Claim Algorithm

1. **Idempotency fast-path:** Look up `idempotency_keys` by `(rider_id, idempotency_key)` (see Section 11). If present, verify `request_hash` and replay exact stored `(response_status, response_body)`.
2. **Candidate discovery (Redis Lua script):**  
   For radius tiers **`[5 km, 10 km]`** (single expansion; `MATCH_RADIUS_KM`, `MATCH_RADIUS_EXPANDED_KM`):
   - First check `GET routesync:epoch` matches `expected_epoch`; if missing or changed, trigger singleflight epoch rebuild (Section 14) and retry once (return `503 EPOCH_REBUILDING` if rebuild fails). Because rebuild clears `drivers:geo`, matching immediately after `DEL routesync:epoch` returns `409 NO_DRIVER_FOUND` until a driver pings again.
   - Execute `GEOSEARCH drivers:geo FROMLONLAT $lng $lat BYRADIUS $r km ASC COUNT $count WITHDIST` (straight-line / haversine; `MATCH_CANDIDATE_COUNT = 25`).
   - Require `SISMEMBER drivers:available $driver_id == 1` and `SISMEMBER drivers:on_trip $driver_id == 0`.
   - Read `ZSCORE drivers:seen $driver_id`; if missing or `< server_now_ms - stale_ttl_ms` (default 30,000 ms), **lazily remove** from `drivers:geo` and `drivers:seen` and skip.
   - Return up to `MATCH_CANDIDATE_COUNT` fresh `(driver_id, distance_m)` pairs nearest-first.
3. **Atomic claim (PostgreSQL single-statement CTE):**  
   Pass ordered candidate UUIDs `$candidate_ids`, parallel distances `$distances_m`, excluded driver UUIDs `$excluded_driver_ids`, and trip/idempotency metadata into **one SQL round-trip** (initial match shown; re-match variant uses `UPDATE trips ... WHERE id = $trip_id AND status = 'REQUESTED'` instead of `INSERT`):

```sql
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
        NOW(), NOW() + INTERVAL '30 seconds'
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
        jsonb_build_object('trip_id', it.id, 'status', it.status, 'driver_id', it.driver_id, 'offer_expires_at', it.offer_expires_at),
        NOW() + INTERVAL '24 hours'
    FROM inserted_trip it
    RETURNING rider_id
)
SELECT * FROM inserted_trip;
```

> **Note on PostgreSQL `FOR UPDATE SKIP LOCKED` evaluation order:** PostgreSQL applies `ORDER BY` *before* `FOR UPDATE SKIP LOCKED`, and applies `LIMIT` *after* skipping locked rows. Therefore, if Request A locks candidate #1 (`D1`), concurrent Request B skips `D1`, immediately locks candidate #2 (`D2`), and succeeds in the same round-trip with **zero waiting**.  
> Because each query locks at most **1 row**, multi-row lock-ordering deadlocks are impossible inside this statement.

4. **Handle outcomes:**
   - **Row returned (`MATCHED`):** Issue post-commit Redis pipeline (`SADD drivers:on_trip D1`, `SREM drivers:available D1`, `ZREM drivers:geo D1`; if Redis fails return `503 REDIS_UNAVAILABLE` — PG remains committed, reconciler corrects drift), return `201 Created`.
   - **0 rows returned:** Expand from `MATCH_RADIUS_KM` (`5 km`) to `MATCH_RADIUS_EXPANDED_KM` (`10 km`). If `10 km` also returns 0 rows, atomically insert `trips` (`NO_DRIVER_FOUND`) + `trip_events` + `idempotency_keys` (`409`) and return **`409 Conflict` (`NO_DRIVER_FOUND`)**.
   - **`23505 unique_violation`:**
     - On `idempotency_keys` PK or `uq_trips_rider_idempotency`: concurrent duplicate retry — re-read `idempotency_keys` and replay the winning response.
     - On `uq_trips_active_rider`: rider already has an active trip — roll back and return `409 Conflict` (`ACTIVE_TRIP_EXISTS`).
     - On `uq_trips_active_driver`: impossible unless `drivers.availability_status` drifted out of sync with `trips` — roll back (**zero double-booking**), increment `routesync_match_claim_failures_total{reason="invariant_violation"}`, log at `ERROR`, and retry next candidate.

### 4.4 Proof of Correctness Under Concurrency, Crashes & Retries

| Scenario | Why Double-Booking Cannot Happen |
| :--- | :--- |
| **5,000 concurrent requests see the same driver `D1`** | Only one transaction acquires the row lock on `drivers(id=D1)` while `availability_status = 'AVAILABLE'`. All others skip `D1` via `SKIP LOCKED` and grab `D2..Dn`. Even if `drivers` drifted, `uq_trips_active_driver` rejects a second active trip row at the index level. |
| **Go service crashes after PG `COMMIT`, before Redis `ZREM`** | Redis temporarily still lists `D1` in `drivers:geo` (ghost candidate). Next matcher tries `D1`, Postgres rejects because `availability_status = 'ON_TRIP'`, and matcher cleans up Redis (plus the reconciler fixes stragglers). |
| **Go service crashes mid-transaction** | PostgreSQL automatically rolls back the uncommitted transaction; neither `drivers` nor `trips` nor `idempotency_keys` changes. |
| **Redis flushed / restarted / epoch changed** | Next location write detects missing/changed `routesync:epoch`, triggers rebuild from **fresh pings only** while re-hydrating `ON_TRIP` flags from Postgres. During rebuild, matching returns `503`. Even during any sub-second race window, Postgres blocks double-assignment. |
| **Rider retries timed-out `POST /v1/trips`** | `idempotency_keys` replays the exact stored response (`201` or `409 NO_DRIVER_FOUND`). Distinct keys from the same rider are blocked by `uq_trips_active_rider`. |
| **Driver offer times out while driver taps Accept** | Both paths guard on `WHERE status = 'MATCHED' AND offer_expires_at > NOW()` (accept) vs `WHERE status = 'MATCHED' AND offer_expires_at <= NOW()` (timeout reaper) plus `version`. Exactly one wins; the loser gets `409` / 0 rows. |
| **Multiple Go instances (v2)** | Zero in-process mutexes are used for correctness. Postgres serialization and unique indexes hold identically across N instances. |

### 4.5 Rejected Simpler Alternatives

- **`SELECT ... FOR UPDATE` (without `SKIP LOCKED`):** Serializes competing requests head-of-line behind `D1`, exhausting `pgxpool` and destroying p95 latency under contention.
- **In-process Go `sync.Mutex`:** Breaks across multiple instances and rolling restarts.
- **Redis-only `SETNX` / Lua lock without DB uniqueness:** Splits source of truth, loses locks on Redis restart/failover, and suffers lease-expiry races under GC pauses/network stalls.
- **Auto-accept (skipping `MATCHED`):** Leaves riders stranded when a driver's phone is locked, out of signal, or ignoring offers.

---

## 5. Driver Location Ingestion & Stale-Driver Eviction

### 5.1 Ingestion Path (Phase 3 Update — see `ADR-029`)

- **Primary transport:** `PUT /v1/drivers/location` (HTTP keep-alive), auth required, **`driver` role only** (driver ID taken strictly from token `sub`), rate limited per driver ID. Returns **`202 Accepted`** with `{"accepted": n, "dropped_out_of_order": m}`.
- **Secondary transport (optional, future):** WebSocket frame `{"type": "location.update", ...}` (not required for v1 targets).
- **Batch payload:** Bare JSON array of `{"lat","lng","ts"}` objects (`ts` is RFC 3339, driver device time used only for out-of-order checks):
  ```json
  [
    {
      "lat": 12.9716,
      "lng": 77.5946,
      "ts": "2026-12-20T05:00:00Z"
    }
  ]
  ```
  *(Driver identity is always taken from the authenticated token subject, never from the JSON body. Max batch size is `LOCATION_MAX_BATCH`, default **50**; larger batches return `400 BATCH_TOO_LARGE`.)*
- **Validation:**
  - Empty array or any malformed point (`lat ∉ [-90, 90]`, `lng ∉ [-180, 180]`, missing required field, invalid RFC 3339 `ts`) rejects the **entire batch** with `400 VALIDATION_ERROR` and performs zero Redis writes.
  - Out-of-order timestamps (strictly older than the driver's last-accepted `ts`) are **not** errors; they are dropped and counted in `dropped_out_of_order`.
  - Freshness scores in `drivers:seen` always use **`server_now_ms`** (never device clock).
- **Status invariant:** Location pings **never** change a driver's `AVAILABLE`/`OFFLINE`/`ON_TRIP` status. Drivers (or admins) must explicitly call `PUT /v1/drivers/:id/availability`.

### 5.2 Synchronous Lua Batch Execution (Option A)

1. Auth middleware extracts `driver_id` (`claims.Subject`) and verifies `driver` role; **per-driver rate limiter** checks token bucket (Section 15), returning `429 RATE_LIMITED` if exceeded.
2. Handler validates batch length (`LOCATION_MAX_BATCH`, default `50`) and every point synchronously.
3. Handler executes **one Redis Lua script call** (`EVALSHA` with `EVAL` fallback on `NOSCRIPT`) under `REDIS_OP_TIMEOUT` (default `50ms`), returning exact `{"accepted": n, "dropped_out_of_order": m}` in `202 Accepted`.
4. The async coalescing micro-batcher from `ADR-004` is deferred until Phase 6 load testing (`T1`) shows it is needed.

### 5.3 Redis Location Update Lua Script (Epoch Check + `drivers:available` & `ON_TRIP` Guards)

```lua
-- KEYS[1]: drivers:geo
-- KEYS[2]: drivers:seen
-- KEYS[3]: drivers:on_trip
-- KEYS[4]: drivers:last_ts
-- KEYS[5]: routesync:epoch
-- KEYS[6]: drivers:available
-- ARGV[1]: driver_id
-- ARGV[2]: expected_epoch
-- ARGV[3]: server_now_ms
-- ARGV[4..]: repeating triples (lat, lng, normalized_utc_rfc3339nano_ts)

local cur_epoch = redis.call('GET', KEYS[5])
if (not cur_epoch) or (cur_epoch ~= ARGV[2]) then
    return { -1, cur_epoch or '' }
end

local last_ts = redis.call('HGET', KEYS[4], ARGV[1])
local is_on_trip = redis.call('SISMEMBER', KEYS[3], ARGV[1])
local is_available = redis.call('SISMEMBER', KEYS[6], ARGV[1])
local accepted = 0
local dropped = 0
local newest_lat = nil
local newest_lng = nil

for i = 4, #ARGV, 3 do
    local lat = ARGV[i]
    local lng = ARGV[i + 1]
    local ts = ARGV[i + 2]
    if last_ts ~= false and ts < last_ts then
        dropped = dropped + 1
    else
        last_ts = ts
        newest_lat = lat
        newest_lng = lng
        accepted = accepted + 1
    end
end

if accepted > 0 then
    redis.call('HSET', KEYS[4], ARGV[1], last_ts)
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
    if is_available == 1 and is_on_trip == 0 then
        redis.call('GEOADD', KEYS[1], newest_lng, newest_lat, ARGV[1])
    end
end

return { 1, accepted, dropped }
```

### 5.4 Stale-Driver Eviction (Two-Layer Defense)

Configurable threshold: **`STALE_DRIVER_TTL = 30s`** (with `RECONCILE_INTERVAL = 10s`, per Phase 2 Addendum `ADR-020`).

1. **Layer 1 — Background Stale-Driver Reconciliation (every 10 s):** Removes expired heartbeats from Redis and marks stale `AVAILABLE` drivers `OFFLINE` in **both Redis and PostgreSQL** (guarded so `ON_TRIP` drivers are never modified; see full details in Section 13).
2. **Layer 2 — Lazy Read-Time Filter (inside matching Lua):** Drops expired candidates from `GEOSEARCH` results immediately and removes them from `drivers:geo`, even if the background reconciler is delayed.

### 5.5 Phase 6 Ingestion Targets & Telemetry

- Target sustained rate: **1,000 location updates/s** (client-batched HTTP `PUT /v1/drivers/location`, 60 s gating run in Phase 6; 10-min soak planned as a later final run).
- Telemetry: `routesync_location_updates_total{result}` (`accepted`, `out_of_order`, `rejected`), `routesync_location_batch_size`, and `routesync_ratelimit_rejections_total`.

---

## 6. Trip Lifecycle & State Machine

### 6.1 State Transition Diagram

The v1 lifecycle has **7 states**: `REQUESTED`, `MATCHED` (offer pending), `ACCEPTED`, `IN_PROGRESS`, `COMPLETED`, `CANCELLED`, `NO_DRIVER_FOUND`.

```mermaid
stateDiagram-v2
    [*] --> REQUESTED : Rider requests trip (POST /v1/trips)
    REQUESTED --> MATCHED : Driver claimed (offer_expires_at = NOW + 30 s)
    REQUESTED --> NO_DRIVER_FOUND : No candidate in 5 km or 10 km / max attempts
    REQUESTED --> CANCELLED : Rider cancels (or System)

    MATCHED --> ACCEPTED : Driver accepts before 30 s timeout
    MATCHED --> REQUESTED : Driver declines OR 30 s offer timeout (re-match)
    MATCHED --> CANCELLED : Rider cancels (releases driver to AVAILABLE)

    ACCEPTED --> IN_PROGRESS : Driver starts trip
    IN_PROGRESS --> COMPLETED : Driver completes trip (only allowed exit)

    COMPLETED --> [*]
    CANCELLED --> [*]
    NO_DRIVER_FOUND --> [*]
```

> **Note on synchronous v1 creation:** On `POST /v1/trips`, the service attempts matching inline (`5 km` → `10 km`) and persists directly as `MATCHED` (recording `from_status='REQUESTED', to_status='MATCHED'` in `trip_events`) or `NO_DRIVER_FOUND` (returning `409 Conflict`). Persisting `REQUESTED` as a valid state supports re-matching cleanly after decline/timeout.

### 6.2 Full State Transition Table

Every transition runs inside a PostgreSQL transaction and appends a row to `trip_events`. The rightmost column marks whether the transition guard is enforced directly by a SQL `WHERE` clause.

| # | From State | To State | Actor | Trigger / Endpoint | Driver Status Change (Same Tx) | Enforced by SQL `WHERE` Clause? |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | *(new)* | `MATCHED` | `SYSTEM` | `POST /v1/trips` (claim succeeds) | `AVAILABLE` → `ON_TRIP` | **Yes** (`WHERE d.availability_status = 'AVAILABLE'` + `FOR UPDATE SKIP LOCKED` + `uq_trips_active_driver`) |
| 2 | *(new)* | `NO_DRIVER_FOUND` | `SYSTEM` | `POST /v1/trips` (5 km & 10 km empty) | None | **Partial** (`INSERT` + `uq_trips_rider_idempotency` / `uq_trips_active_rider`; HTTP returns `409`) |
| 3 | `REQUESTED` | `MATCHED` | `SYSTEM` | Re-match after decline/timeout | `AVAILABLE` → `ON_TRIP` | **Yes** (`WHERE id = $trip_id AND status = 'REQUESTED' AND version = $v` + driver `AVAILABLE`) |
| 4 | `REQUESTED` | `NO_DRIVER_FOUND` | `SYSTEM` | Re-match finds no candidates / `match_attempts >= 3` | None | **Yes** (`WHERE id = $trip_id AND status = 'REQUESTED' AND version = $v`) |
| 5 | `REQUESTED` | `CANCELLED` | `RIDER` / `SYSTEM` | `POST /v1/trips/:id/cancel` | None | **Yes** (`WHERE id = $trip_id AND status IN ('REQUESTED','MATCHED') AND rider_id = $actor_id AND version = $v`) |
| 6 | `MATCHED` | `ACCEPTED` | `DRIVER` | `POST /v1/trips/:id/accept` | Remains `ON_TRIP` | **Yes** (`WHERE id = $trip_id AND status = 'MATCHED' AND driver_id = $actor_id AND offer_expires_at > NOW() AND version = $v`) |
| 7 | `MATCHED` | `REQUESTED` | `DRIVER` | `POST /v1/trips/:id/decline` | `ON_TRIP` → `AVAILABLE` (driver added to `excluded_driver_ids`) | **Yes** (`WHERE id = $trip_id AND status = 'MATCHED' AND driver_id = $actor_id AND version = $v`) |
| 8 | `MATCHED` | `REQUESTED` | `SYSTEM` | 30 s Offer Timeout Reaper | `ON_TRIP` → `OFFLINE` (driver added to `excluded_driver_ids`) | **Yes** (`WHERE id = $trip_id AND status = 'MATCHED' AND offer_expires_at <= NOW() AND version = $v`) |
| 9 | `MATCHED` | `CANCELLED` | `RIDER` | `POST /v1/trips/:id/cancel` | `ON_TRIP` → `AVAILABLE` | **Yes** (`WHERE id = $trip_id AND status IN ('REQUESTED','MATCHED') AND rider_id = $actor_id AND version = $v`) |
| 10 | `ACCEPTED` | `IN_PROGRESS` | `DRIVER` | `POST /v1/trips/:id/start` | Remains `ON_TRIP` | **Yes** (`WHERE id = $trip_id AND status = 'ACCEPTED' AND driver_id = $actor_id AND version = $v`) |
| 11 | `IN_PROGRESS` | `COMPLETED` | `DRIVER` | `POST /v1/trips/:id/complete` | `ON_TRIP` → `AVAILABLE` | **Yes** (`WHERE id = $trip_id AND status = 'IN_PROGRESS' AND driver_id = $actor_id AND version = $v`) |

> **Explicitly disallowed transitions (rejected with `409 Conflict`):**
> - Rider cancel in `ACCEPTED`, `IN_PROGRESS`, or any terminal state.
> - Any cancellation or state other than `COMPLETED` once in `IN_PROGRESS`.
> - Driver accept after `offer_expires_at <= NOW()`.
> - Any exit from terminal states (`COMPLETED`, `CANCELLED`, `NO_DRIVER_FOUND`).

### 6.3 Transition Guard Pattern (v1: No Request `version` Field)

In v1, transition endpoints accept **no `version` field** in the request body. Transitions are guarded strictly by allowed `status`, actor, and `offer_expires_at` in SQL `WHERE`, while `trips.version` still increments and is written to `trip_events`:

```sql
UPDATE trips
SET status     = $new_status,
    version    = version + 1,
    updated_at = NOW()
    -- plus state-specific timestamp column (and offer_expires_at = NULL when leaving MATCHED)
WHERE id     = $trip_id
  AND status = ANY($allowed_from_statuses)
  AND (
      ($actor_type = 'DRIVER' AND driver_id = $actor_id) OR
      ($actor_type = 'RIDER'  AND rider_id  = $actor_id) OR
      ($actor_type = 'SYSTEM')
  )
  AND ($require_live_offer = FALSE OR offer_expires_at > NOW())
RETURNING *;
```

- **0 rows updated:** Read current row to distinguish `404 TRIP_NOT_FOUND`, `403 FORBIDDEN` (wrong actor), `409 OFFER_EXPIRED` (accept after `offer_expires_at <= NOW()`), and `409 INVALID_TRIP_STATE` (illegal transition).
- **On release (PostgreSQL commit first, then Redis using Phase 3 `503` policy):**
  - `COMPLETED`, `MATCHED -> CANCELLED`, or driver `decline`: update `drivers` to `AVAILABLE` (`active_trip_id = NULL`) in the same tx; post-commit Redis `SREM drivers:on_trip`, `SADD drivers:available`. **Driver re-enters `drivers:geo` only on their next location ping** (driver apps should ping upon returning to `AVAILABLE`).
  - Offer timeout (`OFFER_REAPER_INTERVAL = 5s`): update `drivers` to `OFFLINE` (`active_trip_id = NULL`) in the same tx; post-commit Redis `SREM drivers:on_trip`, `SREM drivers:available`, `ZREM drivers:geo`, `ZREM drivers:seen`.

---

## 7. WebSocket Layer

### 7.1 Design Choices & Authentication

- **Library:** `coder/websocket` (formerly `nhooyr.io/websocket`) — native `context.Context` support, clean concurrent read/write semantics.
- **Role:** Real-time **server-to-client push** for live offers, trip status updates, and throttled driver location. All authoritative state mutations stay on **REST HTTP**.
- **Single-use ticket auth (no raw user IDs):**
  1. Authenticated client calls `POST /v1/ws/ticket` (with `Authorization: Bearer <15m-hmac-token>`).
  2. Server stores a CSPRNG ticket in Redis: `SET ws:ticket:<ticket> '{"role":"rider","user_id":"..."}' EX 30`.
  3. Client connects to `GET /v1/ws?ticket=<ticket>`.
  4. Server executes atomic **`GETDEL ws:ticket:<ticket>`**. Missing, expired, or reused ticket → `401 Unauthorized`.

### 7.2 Connection Management

- **Registry:** `Hub` tracks connected sockets keyed by `UserKey{Role: rider|driver, ID: uuid}` → `map[connID]*Client` (max 2–3 sockets per user; evict oldest on overflow).
- **Safe unregister:** On disconnect, delete *only* the entry matching `connID` so a dying socket cannot delete a freshly reconnected socket for the same user.
- **Footprint:** 2 goroutines/socket (reader + writer). At **500 concurrent connections**, ~1,000 goroutines and ~10–15 MB RAM.
- **Delivery guarantee:** At-least-once push via the `trip_events` outbox dispatcher (Option C: polled every `OUTBOX_POLL_INTERVAL=200ms` in batches of `OUTBOX_BATCH=100`; nudge channel noted as a possible later optimization). Clients deduplicate on `(trip_id, trip_version)`.
- **Offline resync (no WebSocket replay in v1):** Events for offline recipients are marked dispatched (Option C) so offline rows never head-of-line block live users. On reconnect, clients call `GET /v1/trips/active` or `GET /v1/trips/:id` to resync authoritative state.
- **Recipient resolution:** The dispatcher `JOIN`s `trip_events` with `trips` on `trip_id`. For `decline`, `timeout`, and `cancel` events where `trips.driver_id` may be cleared, it falls back to `payload.declined_driver_id`, `payload.timed_out_driver_id`, or `payload.released_driver_id`. Admin WebSockets are not supported in v1.

### 7.3 Message Schema (Phase 5 — `trip.event`)

```json
{
  "type": "trip.event",
  "trip_id": "9f1c2e7a-...",
  "trip_version": 3,
  "status": "ACCEPTED",
  "occurred_at": "2026-12-20T04:01:12.441Z",
  "driver_id": "3c7b9a10-..."
}
```

**Per-role fields (strictly scoped):**
- **Rider receives:** `type`, `trip_id`, `trip_version`, `status`, `occurred_at`, plus `driver_id` (when assigned), `pickup_distance_m`, `offer_expires_at` (when `MATCHED`), `cancel_reason` (when `CANCELLED`). Never pickup/dropoff coordinates, `excluded_driver_ids`, `idempotency_key`, or `match_attempts`.
- **Driver receives:** `type`, `trip_id`, `trip_version`, `status`, `occurred_at`, plus `pickup_lat`, `pickup_lng`, `dropoff_lat`, `dropoff_lng`, `pickup_distance_m`, `offer_expires_at` (when `MATCHED`). Never `rider_id`, `excluded_driver_ids`, `idempotency_key`, or `cancel_reason`.

| Direction | `type` | Description |
| :--- | :--- | :--- |
| Server → Client | `trip.event` | Authoritative transition (`MATCHED`, `ACCEPTED`, `IN_PROGRESS`, `COMPLETED`, `CANCELLED`, `NO_DRIVER_FOUND`, `REQUESTED`). |

*(Live `trip.driver_location` push, Redis Pub/Sub, multi-instance fan-out, admin WebSockets, and WebSocket replay are not in Phase 5.)*

### 7.4 Backpressure Handling

- Each `*Client` owns a dedicated writer goroutine draining a bounded channel `send chan []byte` (capacity **`WS_SEND_BUFFER=64`**).
- **Non-blocking enqueue:** If the outbound buffer is full when pushing a `trip.event`, close that connection with close code **`1013` (*Try Again Later*)** immediately. Never block the outbox dispatcher.
- **Outbox Option C rule:** Mark `trip_events.dispatched_at = NOW()` (`WHERE id = $1 AND dispatched_at IS NULL`) when all live recipients were enqueued or when no recipient is live. A failed enqueue closes the slow socket with `1013` so the client resyncs on reconnect.

### 7.5 Heartbeats & Reconnection

- **Server Ping:** Every **`WS_PING_INTERVAL=20s`**.
- **Pong Timeout:** **`WS_PONG_TIMEOUT=30s`** — connections failing to answer pings within `WS_PONG_TIMEOUT` are closed.
- **Graceful shutdown:** Server sends close frame `1001 Going Away` to every client before exit (Section 16).
- **Client reconnect:** Exponential backoff with full jitter (`0.5 s → 1 s → 2 s → 4 s → max 30 s`), requesting a fresh WS ticket and syncing authoritative state via `GET /v1/trips/active`.

---

## 8. Failure Modes & User Experience

| Failure | System Behavior | Invariant Impact | What the User Sees |
| :--- | :--- | :--- | :--- |
| **Redis down / unreachable** | `/readyz` marks Redis degraded. Matching, WS ticket issuance, and location ingest return `503 Service Unavailable` + `Retry-After`. **Active trip transitions (`ACCEPTED`, `IN_PROGRESS`, `COMPLETED`) keep working** via PostgreSQL. | Zero double-bookings. | New riders: *"Service temporarily unavailable — retry shortly."* Active trips continue; map pin freezes. |
| **Redis restarted / flushed / epoch changed** | Lua script detects missing or changed `routesync:epoch` → triggers Epoch Rebuild (Section 14): clears untrusted geo data, re-hydrates `ON_TRIP` flags from PG, rebuilds `drivers:geo` solely from fresh pings. Matching returns `503` until rebuild completes. | Zero double-bookings. | Brief pause in new matching while fresh pings repopulate the index. |
| **PostgreSQL down / pool saturated** | Timeouts fire (Section 12); load shedding returns `503 Service Unavailable` + `Retry-After`. Assignments are **never** silently dropped. Open WS connections emit `system.degraded` (avoiding reconnect storms). Location ingestion continues updating Redis. | Zero double-bookings; uncommitted txs roll back. | *"Temporary connection issue — retrying."* Active trips resume when DB recovers. |
| **Go service crash (`SIGKILL`) mid-claim** | Uncommitted PG tx rolls back cleanly; driver remains `AVAILABLE` with `active_trip_id = NULL`. Committed txs survive with `trip_events.dispatched_at IS NULL` and replay on restart. | Zero double-bookings; zero stuck `ON_TRIP` drivers. | Brief disconnect; reconnect shows authoritative DB state. |
| **Client retries timed-out `POST /v1/trips`** | `idempotency_keys` replays the exact stored response (`201` or `409 NO_DRIVER_FOUND`). | Zero duplicate trips. | Same exact response as the original request. |
| **Driver offline during `MATCHED` offer** | 30 s offer timeout reaper moves `MATCHED -> REQUESTED`, marks driver `OFFLINE`, adds driver to `excluded_driver_ids`, re-matches next candidate (or `NO_DRIVER_FOUND`). | Driver released atomically in PG. | Rider stays on *"Finding your driver…"* and gets next offer; driver sees missed offer and offline state. |
| **Driver offline during `IN_PROGRESS`** | Trip remains `IN_PROGRESS` (**never auto-cancelled**; only `COMPLETED` allowed). Emits `trip.driver_stale`. | Driver lock preserved. | Rider sees *"Driver signal lost — last updated X s ago."* Driver reconnects and completes trip. |
| **Rider disconnects** | Trip lifecycle continues unaffected; outbox persists events. | None. | Reconnect fetches new WS ticket and syncs `GET /v1/trips/active`. |
| **Slow / stalled WS client** | Drops ephemeral frames at 50% queue; closes with `1013` if full of critical frames. | Other 499 clients unaffected. | Client reconnects and resyncs. |
| **Network partition (v2 multi-instance)** | Partitioned Go instances fail fast (`503`) on DB timeouts. Single-leader Postgres + partial unique index prevents split-brain. | Zero double-bookings. | Load balancer shifts traffic to healthy instances. |

---

## 9. Verification Plan

No target below is claimed as met. Every target is verified via reproducible scripts run against the local Docker Compose stack with **pinned CPU and memory limits** on every container (Go, PostgreSQL, Redis).

### 9.1 Test Environment & Baseline

- Record host specs, Compose `deploy.resources.limits` (CPU/RAM per container), Go version, Postgres `max_connections`/`shared_buffers`, and Redis `maxmemory`.
- Seed 5,000 drivers + 10,000 riders across a 15 km × 15 km urban grid (uniform and 80%-in-1 km² hot-spot distributions).
- Clients authenticate using 15 min HMAC tokens and connect WS via `POST /v1/ws/ticket`.

### 9.2 Load, Correctness & Robustness Test Suite

Phase 6 gating runs use the **short durations** below (the original 10-minute / 30-minute soak durations remain planned as a **later final run**, not dropped targets). `T3b`–`T3d` and the `SIGKILL` crash drill are **DEFERRED** (not dropped). Stale-driver reconciliation (`STALE_DRIVER_TTL=30s`, `RECONCILE_INTERVAL=10s`) is covered by the Phase 3 integration test suite.

| Test | Profile (Phase 6 Gating) | Pass Criteria |
| :--- | :--- | :--- |
| **T1: Sustained Location Ingestion** | 1,000 updates/s for **60 s** (10-min soak deferred to final run) across 500 `AVAILABLE` drivers (batch size 2, 1 req/s/driver), 5% out-of-order timestamps, + 1 abusive driver exceeding rate limit. | Zero `5xx` errors; non-abusive `202` rate = 100%; abusive driver receives `429`. Report p50/p95/p99, error rate, and 202/429/503 counts. |
| **T2: Steady-State Match Latency SLA** | **150 match req/s** + **1,000 updates/s** + **500 open WS connections** for **5 min** (10-min soak deferred to final run), cycling matched trips promptly across 2,000 drivers & 2,000 riders. | **Gate: match p95 < 100 ms**. SQL Invariants 1, 3, 4 = 0 rows. Report p50/p95/p99 and error counts. |
| **T3: 5,000 Concurrent Match Burst** | 5,000 concurrent `POST /v1/trips` requests (5,000 unique riders vs 500 hot-spot drivers, `sync.WaitGroup` barrier). | **0 double-bookings** (SQL Invariants 1, 3, 4 = 0 rows). Only `201`, `409`, or `503` responses (zero unhandled `500`s). **Latency reported only, not gated.** |
| **T3b: Idempotency Test** | Sequential & concurrent duplicate `Idempotency-Key` retries + mismatched payload. | **DEFERRED** (covered by Phase 4 integration tests; formal harness drill deferred). |
| **T3c: Offer Timeout Test** | Unanswered offer expiry after `OFFER_TTL=30s` + `OFFER_REAPER_INTERVAL=5s`. | **DEFERRED** (covered by Phase 4 integration tests; formal harness drill deferred). |
| **T3d: Crash Test (Mid-Claim `SIGKILL`)** | `docker kill -s SIGKILL` mid-claim × 5, restart & verify invariants. | **DEFERRED** (not dropped). |
| **T4: 500 WebSocket Fan-Out** | 500 ticket-authenticated WS connections (250 riders + 250 drivers); trigger 250 matches (1 event per connection = 500 deliveries). (30-min soak + stalled readers deferred to final run.) | All **500/500** connections receive their expected role-scoped `trip.event` within 10 s. |
| **T5: Redis Outage & Epoch Rebuild** | Under steady load with active `ON_TRIP` drivers: `docker compose stop redis`, confirm `503`s, `docker compose start redis`, confirm recovery, then **`DEL routesync:epoch`** (since AOF preserves it across restart). | `503` responses during outage; `routesync_epoch_rebuilds_total` increments after `DEL routesync:epoch`; `ON_TRIP` guards survive; SQL Invariants 1, 3, 4 = 0 rows. |
| **T6: Postgres Pause Mid-Claim** | During a concurrent claim burst (200 matches vs 200 drivers), `docker compose pause postgres` for 3 s, then `unpause`. | `/readyz` recovers to `200`; **0 inconsistent driver rows** (SQL Invariants 1, 3, 4 = 0 rows). |
| **T7: Graceful Shutdown (`SIGTERM`)** | Under steady load + 100 open WS connections in container, record `go_goroutines` from `:9090/metrics` before load and after clients disconnect (before exit), then send `SIGTERM`. | All 100 WS clients receive close frame `1001`; container exits with code `0` within `SHUTDOWN_TIMEOUT` (`15s`). Report `go_goroutines` delta. |

### 9.3 SQL Invariants (Must Return 0 Rows After Every Test)

**Invariant 1 — Zero driver double-bookings (active snapshot):**
```sql
SELECT driver_id, COUNT(*) AS active_trip_count, array_agg(id) AS trip_ids
FROM trips
WHERE driver_id IS NOT NULL
  AND status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')
GROUP BY driver_id
HAVING COUNT(*) > 1;
```

**Invariant 2 — Zero historical overlapping trips per driver (interval proof):**
```sql
WITH driver_trips AS (
    SELECT
        id,
        driver_id,
        matched_at,
        COALESCE(completed_at, cancelled_at, NOW()) AS ended_at,
        LAG(COALESCE(completed_at, cancelled_at))
            OVER (PARTITION BY driver_id ORDER BY matched_at, id) AS prev_ended_at
    FROM trips
    WHERE driver_id IS NOT NULL
      AND matched_at IS NOT NULL
)
SELECT *
FROM driver_trips
WHERE prev_ended_at IS NOT NULL
  AND matched_at < prev_ended_at;
```

**Invariant 3 — Zero rider double-bookings:**
```sql
SELECT rider_id, COUNT(*) AS active_trip_count, array_agg(id) AS trip_ids
FROM trips
WHERE status IN ('REQUESTED', 'MATCHED', 'ACCEPTED', 'IN_PROGRESS')
GROUP BY rider_id
HAVING COUNT(*) > 1;
```

**Invariant 4 — `drivers` projection matches `trips` truth:**
```sql
SELECT
    d.id AS driver_id,
    d.availability_status,
    d.active_trip_id,
    t.id AS actual_trip_id,
    t.status AS trip_status
FROM drivers d
FULL OUTER JOIN trips t
  ON t.driver_id = d.id
 AND t.status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')
WHERE (d.availability_status = 'ON_TRIP' AND (t.id IS NULL OR d.active_trip_id IS DISTINCT FROM t.id))
   OR (t.id IS NOT NULL AND (d.availability_status IS DISTINCT FROM 'ON_TRIP' OR d.active_trip_id IS DISTINCT FROM t.id));
```

**Invariant 5 — Outbox drained after settle window (10 s):**
```sql
SELECT COUNT(*) AS undispatched_events
FROM trip_events
WHERE dispatched_at IS NULL;
-- Must equal 0
```

---

## 10. Phased Build Plan

| Phase | Milestone | Deliverables | Exit Criteria |
| :--- | :--- | :--- | :--- |
| **Phase 1: Skeleton & Health** | Repo, infra & health | Go/Gin skeleton, `docker-compose.yml` with CPU/RAM limits (Postgres 16, Redis 7), config/env loader, `log/slog` JSON logger, `/healthz`, `/readyz`, graceful shutdown. | Clean `docker compose up`, both deps healthy, `/healthz` 200, `/readyz` 200/503. |
| **Phase 2: Schema & Driver Registry** | Schema, auth & drivers | `golang-migrate` SQL schema (`riders`, `drivers`, `trips`, `idempotency_keys`, `trip_events`), driver CRUD & conditional availability (`POST /v1/drivers`, `GET /v1/drivers/:id`, `PUT /v1/drivers/:id/availability`), HMAC 15 min `TokenVerifier`, server-generated `X-Request-ID`, standard error body, `:9090/metrics` scaffold, rate limiter unit-tested (unmounted). | `make migrate` idempotent, unit + integration tests pass, `uq_trips_active_driver` rejects double active trips. |
| **Phase 3: Location Pipeline** | Ingestion, rate limit & epoch | Client-batched `PUT /v1/drivers/location`, mount per-driver rate limiter **with 5 min idle-entry eviction**, bounded coalescing batcher with `503` load shedding, Lua script with `routesync:epoch` check + rebuild coordinator, 10 s stale-driver reconciler (`STALE_DRIVER_TTL=30s`), finalize `pgxpool` 150 ms acquire cap decision. | **T1** & **T7** pass; `ON_TRIP` leak prevention & rate limit verified. |
| **Phase 4: Matching & Trips** | Zero-double-book core | `5 km → 10 km` Redis lookup Lua, single-CTE `SKIP LOCKED` claim + `idempotency_keys` stored responses, `409 NO_DRIVER_FOUND`, trip REST endpoints (`accept`, `decline`, `start`, `complete`, `cancel`), 30 s offer-timeout reaper. | **T3a**, **T3b**, **T3c** pass all 5 SQL invariants with **0 rows**; illegal state transitions return `409`. |
| **Phase 5: WebSocket & Outbox** | Live real-time push | `POST /v1/ws/ticket` + `GETDEL`, `coder/websocket` gateway, `Hub` with safe `connID` unregister, `1013` slow-client close, `20s` Ping / `30s` Pong timeout, `trip_events` outbox dispatcher, `GET /v1/trips/active`, close frame `1001` on shutdown. | **T4** passes; stalled clients isolated. |
| **Phase 6: Verification & Chaos** | Hardening & benchmarks | Full **T1–T7** suite, recorded benchmark report (steady-state p50/p95/p99 + 5,000-burst report + Compose limits), `SIGKILL` crash drill (**T3d**), Redis `FLUSHALL`/epoch drill (**T5**), graceful shutdown drill (**T6**), Prometheus metrics registration on `:9090`. | Reproducible report committed; all 5 SQL invariants return 0 rows after every test. |
| **Phase 7: Horizontal Scale (Post-v1)** | Multi-instance readiness | Redis Pub/Sub WS fan-out, PG advisory locks for single-shot reapers, PgBouncer config, Compose profile with 2+ Go instances behind LB. | **T3a** + **T4** pass across 2+ instances with zero changes to matching/schema. |

---

## 11. Idempotency (`Idempotency-Key`)

- **Scope:** Mandatory `Idempotency-Key` header on `POST /v1/trips` (missing header → `400 Bad Request`; max length 128 bytes).
- **Storage:** PostgreSQL `idempotency_keys` table keyed by `(rider_id, idempotency_key)` storing `request_hash` (SHA-256 of canonical `pickup_lat`/`pickup_lng`/`dropoff_lat`/`dropoff_lng` payload), `trip_id`, `response_status`, `response_body`, and `expires_at` (`NOW() + IDEMPOTENCY_TTL`, default `24h`).
- **Execution flow:**
  1. Pre-check `idempotency_keys` before calling Redis. If found:
     - If `request_hash` matches → return exact stored `(response_status, response_body)` with header `Idempotency-Replayed: true`.
     - If `request_hash` differs → return `422 Unprocessable Entity` (`IDEMPOTENCY_KEY_REUSED`).
  2. If not found, execute matching and **insert into `idempotency_keys` inside the same transaction** as the `trips` row (covers both `201 MATCHED` and `409 NO_DRIVER_FOUND`).
  3. On concurrent duplicate race (`23505` on `idempotency_keys` PK), roll back cleanly, re-read `idempotency_keys`, and replay the winning response.
- **Cleanup:** A lightweight hourly job deletes rows `WHERE expires_at < NOW()` in small batches (e.g., `LIMIT 1000`).

---

## 12. Timeouts & Context Propagation

Every Redis and PostgreSQL call receives the **derived HTTP request `context.Context`** — never `context.Background()` on a request path — so client disconnects, parent deadlines, and graceful shutdown signals cancel downstream work immediately.

| Operation | Context Timeout | On Timeout / Pool Exhaustion |
| :--- | :--- | :--- |
| Global HTTP request middleware | `2 s` (`http.Server` ReadHeaderTimeout `5 s`, WriteTimeout `10 s`, IdleTimeout `60 s`) | `504 Gateway Timeout` or `503 Service Unavailable` |
| `POST /v1/trips` end-to-end match budget | `500 ms` | `503 Service Unavailable` + `Retry-After: 1` (never silently dropped) |
| Redis `GEOSEARCH` / Lua / `GETDEL` (`REDIS_OP_TIMEOUT`) | `50 ms` (default, configurable; pool dial `500 ms`, read/write `100 ms`) | Fail fast; returns `503` |
| PostgreSQL startup connect (`DB_CONNECT_TIMEOUT`) | `5 s` (default, configurable) | Fail startup with clear error |
| PostgreSQL general query (`DB_QUERY_TIMEOUT`) | `500 ms` (default, configurable) | Roll back / fail request cleanly |
| PostgreSQL `pgxpool` acquire (`POOL_ACQUIRE_TIMEOUT`) | `150 ms` (default, configurable; `context.WithTimeout` on `pool.Acquire`) | `503 Service Unavailable` (`POOL_TIMEOUT`, `Retry-After: 1`) + increment `routesync_db_pool_acquire_timeouts_total` |
| PostgreSQL match claim CTE | `250 ms` (`statement_timeout = '300ms'` per tx) | Roll back cleanly; return `503` |
| PostgreSQL trip transition tx | `500 ms` | Roll back cleanly; return `503` |
| Background workers (outbox, reconciler, reaper) | `5 s` per tick (derived from service root shutdown context) | Log timeout, release locks, retry next tick |
| WebSocket write frame | `5 s` per write | Close slow socket |

Load shedding additionally rejects incoming `POST /v1/trips` requests with `503 Service Unavailable` when active in-flight match count exceeds a configured semaphore threshold (e.g., `MAX_INFLIGHT_MATCHES`, tuned in Phase 5 against `pgxpool` size), ensuring **accepted assignments finish deterministically instead of timing out mid-pileup**.

---

## 13. Stale-Driver Reconciliation

Because Redis holds live heartbeats while PostgreSQL holds authoritative `availability_status`, the two stores could drift if a driver disconnects abruptly or a Redis eviction completes without updating Postgres.

- **Schedule:** Every **10 seconds** (`RECONCILE_INTERVAL`), single background worker started from `main` and stopped by the root context on shutdown (guarded by PG advisory lock in v2).
- **Procedure:**
  1. **Evict expired heartbeats from Redis:** Query `ZRANGEBYSCORE drivers:seen -inf (server_now_ms - stale_ttl_ms) LIMIT 0 500` (`STALE_DRIVER_TTL = 30s`). For each expired member not in `drivers:on_trip`, remove from `drivers:geo` and `drivers:seen`.
  2. **Reconcile PostgreSQL `AVAILABLE` drivers in batches of 500:**
     - Select `AVAILABLE` drivers ordered by `last_seen_at ASC NULLS FIRST, id ASC` in pages of 500.
     - Check membership in `drivers:geo` (`GEOPOS`) and heartbeat score in `drivers:seen` (`ZSCORE`).
     - If present in `drivers:geo` with a fresh `drivers:seen` timestamp, batch-update `last_seen_at` in PostgreSQL (timestamp only — no GPS coordinates).
     - If missing from `drivers:geo` and `COALESCE(last_seen_at, updated_at) < now - STALE_DRIVER_TTL`, mark `OFFLINE` in PostgreSQL using:
       ```sql
       UPDATE drivers
       SET availability_status = 'OFFLINE',
           version             = version + 1,
           updated_at          = NOW()
       WHERE id = ANY($1::uuid[])
         AND availability_status = 'AVAILABLE'
         AND active_trip_id IS NULL;
       ```
       *(If a matcher claimed the driver concurrently, that row is skipped — `ON_TRIP` is never touched or clobbered.)*
  3. **Availability toggle drift repair:** `PUT /v1/drivers/:id/availability` commits PostgreSQL first, then updates Redis (`503` on Redis failure; PG change stays committed, retry safe). The reconciler repairs drift on subsequent ticks.
- **Recovery rule:** Because location pings never change status, a reconciled `OFFLINE` driver must explicitly toggle `PUT /v1/drivers/:id/availability` (`AVAILABLE`) when returning online.

---

## 14. Redis Epoch & Geo Index Rebuild

- **Sentinel key:** `routesync:epoch` (fixed Redis String key holding a UUIDv4). Go caches `expected_epoch` in memory.
- **Cold start (before `/readyz` returns `200`):**
  1. If `routesync:epoch` is missing, set it to a new UUIDv4 (`SET routesync:epoch <uuid> NX`), then read the active value as `expected_epoch`.
  2. Load all `ON_TRIP` drivers from PostgreSQL (`SELECT id FROM drivers WHERE availability_status = 'ON_TRIP'`) into the Redis guard set `drivers:on_trip`.
- **Check on every location write (and planned matching read):** The Lua script compares Redis `GET routesync:epoch` against `expected_epoch`.
  - **Missing** (Redis restarted without persistence, `DEL`, or `FLUSHALL`).
  - **Changed** (Redis restored from an older snapshot, replaced, or manually modified).
- **Rebuild procedure (singleflight-coalesced):**
  1. Mark internal `rebuilding = true` (Phase 4 matching will return `503 Retry-After: 1` while rebuilding).
  2. Delete untrusted spatial/heartbeat/guard keys (`DEL drivers:geo drivers:seen drivers:last_ts drivers:on_trip`). **Old geo data is never trusted.**
  3. Query PostgreSQL for all `ON_TRIP` drivers (`SELECT id FROM drivers WHERE availability_status = 'ON_TRIP'`) and populate `drivers:on_trip` so fresh pings from busy drivers **never** enter `drivers:geo`.
  4. Repopulate `drivers:geo` and `drivers:seen` exclusively from fresh incoming pings.
  5. Generate a fresh `new_epoch` UUIDv4, write `SET routesync:epoch <new_epoch>`, update Go's `expected_epoch = new_epoch`, and set `rebuilding = false`.
  6. For `PUT /v1/drivers/location`, retry the Lua write **once** with the new epoch and return `202` (or `503` if rebuild/retry fails).
- **Observability:** Emit a `WARN` structured log with reason (`missing`|`changed`), duration, and count of hydrated `ON_TRIP` drivers (Prometheus counter registration deferred past Phase 3).

---

## 15. Per-Driver Location Rate Limiting

- **Purpose:** Protect Redis and the bounded ingest queue from misbehaving/looping mobile clients or burst abuse while leaving normal drivers completely unaffected.
- **Algorithm:** Per-`driver_id` **token bucket** in Go memory (keyed by authenticated `driver_id`, never spoofable from payload).
- **Default limits (tuned for 1–3 s client batching):**
  - Sustained refill rate: **2 requests/sec per driver** (6× headroom over 3 s batches, 2× over 1 s batches).
  - Burst capacity: **5 requests** (`LOCATION_RATE_LIMIT_BURST=5`).
  - Idle limiter entries evicted every **5 minutes** (removing entries unseen > 10 minutes), stopped via the root context on shutdown, so memory stays bounded to active drivers.
- **Behavior when exceeded:** Immediately reject with **`429 Too Many Requests`** (`RATE_LIMITED`) + `Retry-After: 1` and skip Redis.

---

## 16. Graceful Shutdown

On receiving `SIGINT` or `SIGTERM`, the service executes a deterministic ordered shutdown within a configurable deadline (default **`15 s`**, matched to container `stop_grace_period: 20s`):

1. **Flip readiness:** Mark `/readyz` as `503` (so load balancers stop routing new traffic immediately).
2. **Stop accepting new HTTP/WS connections:** Call `httpServer.Shutdown(shutdownCtx)` — closes the listener while allowing **all in-flight match and trip requests** to finish naturally.
3. **Stop background match-generating loops:** Cancel context for offer-timeout reaper and stale-driver reconciler (wait for any active tick to finish its current DB tx cleanly).
4. **Flush pending location batch:** Stop accepting new items into `ingestor.queue`, drain remaining buffered items (bounded e.g. `2 s`), flush final Redis pipeline.
5. **Drain outbox dispatcher briefly:** Run one final poll (bounded e.g. `1 s`) to push recently committed `trip_events` before closing sockets.
6. **Close all WebSocket connections cleanly:** Send RFC 6455 close frame **`1001 Going Away`** (reason `"server shutting down"`) to every connected client and wait for writer goroutines to exit (bounded e.g. `2 s`).
7. **Close storage pools:** Close `pgxpool` and Redis client, flush structured logger buffer, exit code `0`.

*(If the 15 s deadline expires, force-close remaining sockets, log an `ERROR` listing which phase timed out, and exit non-zero.)*

---

## 17. Structured Logging & Prometheus Metrics

### 17.1 Structured Logging

- **Library:** Go standard library `log/slog` outputting **JSON** to `stdout` (zero extra dependency).
- **Mandatory correlation fields:** `ts`, `level`, `msg`, `service`, `instance_id`, `request_id`, plus contextual fields where present (`trip_id`, `rider_id`, `driver_id`, `idempotency_key`, `from_status`, `to_status`, `duration_ms`, `epoch`).
- **Privacy / hygiene:** Never log bearer tokens, HMAC secrets, raw WS tickets, or full GPS coordinate streams at `INFO` level (coordinates only at `DEBUG` when explicitly enabled).
- **Log level policy:** `INFO` for lifecycle/state transitions and rebuild events; `WARN` for rate-limit spikes, offer timeouts, epoch mismatch, load shedding; `ERROR` for invariant violations, unexpected DB errors, failed shutdown phases.

### 17.2 Prometheus Metrics (`:9090/metrics` only)

Served on `METRICS_PORT` (default `9090`) at `/metrics` only (no `pprof` or debug handlers). No metric uses `driver_id`, `trip_id`, or `rider_id` as labels. `routesync_ws_dropped_ephemeral_total` is dropped because live `trip.driver_location` push is out of scope in v1.

| Metric | Type | Labels | Purpose |
| :--- | :--- | :--- | :--- |
| `routesync_match_duration_seconds` | Histogram | `result` (`matched`\|`no_driver`\|`rejected_inflight`\|`error`) | End-to-end match latency (buckets: `0.005, 0.01, 0.02, 0.035, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1.0`). |
| `routesync_match_total` | Counter | `result` (`matched`\|`no_driver`\|`rejected_inflight`\|`error`) | Match request outcomes. |
| `routesync_claim_failures_total` | Counter | `reason` (`all_busy_or_locked`\|`invariant_violation`\|`pool_timeout`\|`redis_error`\|`epoch_rebuilding`\|`load_shed`\|`active_rider_conflict`\|`error`) | Claim failures and contention pressure. |
| `routesync_location_updates_total` | Counter | `result` (`accepted`\|`out_of_order`\|`rejected`) | Location point outcomes. |
| `routesync_location_batch_size` | Histogram | — | Batch sizes received on `PUT /v1/drivers/location` (buckets: `1, 2, 5, 10, 20, 35, 50`). |
| `routesync_offers_pending` | Gauge | — | Current count of trips in `MATCHED` state. |
| `routesync_offer_outcomes_total` | Counter | `outcome` (`accepted`\|`declined`\|`timeout`\|`cancelled`) | Offer conversion and timeout rate. |
| `routesync_ws_connections` | Gauge | — | Live WebSocket connection count. |
| `routesync_ws_closed_total` | Counter | `code` (`1001`\|`1013`\|`1011`\|`normal`) | WebSocket close reasons. |
| `routesync_ws_dispatch_lag_seconds` | Histogram | — | Lag from `trip_events.created_at` to WS enqueue. |
| `routesync_outbox_pending` | Gauge | — | Current count of undispatched `trip_events` rows. |
| `routesync_outbox_dispatch_total` | Counter | `result` (`dispatched`\|`error`) | Outbox dispatch attempts. |
| `routesync_stale_reconciled_total` | Counter | `outcome` (`marked_offline`\|`skipped`) | Stale-driver reconciliation activity. |
| `routesync_epoch_rebuilds_total` | Counter | `reason` (`missing`\|`changed`) | Redis epoch rebuild count. |
| `routesync_idempotency_replays_total` | Counter | `status` (`201`\|`409`\|`422`) | Client retry replay volume. |
| `routesync_ratelimit_rejections_total` | Counter | — | Per-driver location rate-limit rejections (`429`). |
| `routesync_db_pool_acquire_timeouts_total` | Counter | — | `pgxpool.Acquire` deadline exceeded count (`503 POOL_TIMEOUT`). |
| Go runtime & process metrics | Standard | — | `go_goroutines`, heap allocation, GC pause quantiles, CPU/RSS via `client_golang` collectors. |

---

## 18. API, Access Policy & Canonical Error Codes

### 18.1 Role Model & Access Policy

Tokens carry `role` ∈ {`rider`, `driver`, `admin`} and `sub` (subject identifier), signed with HMAC-SHA256 (15 min expiry; `TokenVerifier` interface allows drop-in JWT replacement).

| Resource / Action | `admin` | `driver` | `rider` |
| :--- | :--- | :--- | :--- |
| Create driver (`POST /v1/drivers`) | Allowed | `403 FORBIDDEN` | `403 FORBIDDEN` |
| Read driver (`GET /v1/drivers/:id`) | Any driver | Own ID only (`sub == :id`); else `403` | `403 FORBIDDEN` |
| Change driver availability (`PUT /v1/drivers/:id/availability`) | Any driver | Own ID only (`sub == :id`); else `403` | `403 FORBIDDEN` |

- `X-Request-ID` is **always generated server-side as UUIDv4**; any client-supplied `X-Request-ID` is ignored and never echoed.
- Availability `status` must be **exact uppercase** `"AVAILABLE"` or `"OFFLINE"`; any other value (including lowercase or padded whitespace) returns `400 INVALID_STATUS`.

### 18.2 Endpoints (Phases 2–4)

| Method | Path | Allowed Roles | Success | Error Codes |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/healthz` | Public | `200 OK` | — |
| `GET` | `/readyz` | Public | `200 OK` | `503` (dependency body) |
| `POST` | `/v1/drivers` | `admin` | `201 Created` | `400 INVALID_REQUEST`, `400 VALIDATION_ERROR`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `409 VEHICLE_PLATE_EXISTS`, `500 INTERNAL_ERROR` |
| `GET` | `/v1/drivers/:id` | `admin`, `driver` (own ID) | `200 OK` | `400 INVALID_DRIVER_ID`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 DRIVER_NOT_FOUND`, `500 INTERNAL_ERROR` |
| `PUT` | `/v1/drivers/location` | `driver` (own ID from token `sub`) | `202 Accepted` (`{"accepted":n,"dropped_out_of_order":m}`) | `400 INVALID_REQUEST`, `400 VALIDATION_ERROR`, `400 BATCH_TOO_LARGE`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `429 RATE_LIMITED`, `503 REDIS_UNAVAILABLE`, `500 INTERNAL_ERROR` |
| `PUT` | `/v1/drivers/:id/availability` | `admin`, `driver` (own ID) | `200 OK` | `400 INVALID_DRIVER_ID`, `400 INVALID_REQUEST`, `400 INVALID_STATUS`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 DRIVER_NOT_FOUND`, `409 DRIVER_ON_TRIP`, `503 REDIS_UNAVAILABLE`, `500 INTERNAL_ERROR` |
| `POST` | `/v1/riders` | `admin` | `201 Created` | `400 INVALID_REQUEST`, `400 VALIDATION_ERROR`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `409 RIDER_EMAIL_EXISTS`, `500 INTERNAL_ERROR` |
| `GET` | `/v1/riders/:id` | `admin`, `rider` (own ID) | `200 OK` | `400 INVALID_RIDER_ID`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 RIDER_NOT_FOUND`, `500 INTERNAL_ERROR` |
| `POST` | `/v1/trips` | `rider` (requires `Idempotency-Key`) | `201 Created` | `400 INVALID_REQUEST`, `400 VALIDATION_ERROR`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `409 NO_DRIVER_FOUND`, `409 ACTIVE_TRIP_EXISTS`, `422 IDEMPOTENCY_KEY_REUSED`, `503 EPOCH_REBUILDING`, `503 LOAD_SHEDDED`, `503 REDIS_UNAVAILABLE`, `500 INTERNAL_ERROR` |
| `GET` | `/v1/trips/active` | `rider`, `driver` | `200 OK` | `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 TRIP_NOT_FOUND`, `500 INTERNAL_ERROR` |
| `GET` | `/v1/trips/:id` | `admin`, party `rider`/`driver` | `200 OK` | `400 INVALID_TRIP_ID`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 TRIP_NOT_FOUND`, `500 INTERNAL_ERROR` |
| `POST` | `/v1/trips/:id/accept` | assigned `driver` | `200 OK` | `400 INVALID_TRIP_ID`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 TRIP_NOT_FOUND`, `409 INVALID_TRIP_STATE`, `409 OFFER_EXPIRED`, `500 INTERNAL_ERROR` |
| `POST` | `/v1/trips/:id/decline` | assigned `driver` | `200 OK` | `400 INVALID_TRIP_ID`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 TRIP_NOT_FOUND`, `409 INVALID_TRIP_STATE`, `503 REDIS_UNAVAILABLE`, `500 INTERNAL_ERROR` |
| `POST` | `/v1/trips/:id/start` | assigned `driver` | `200 OK` | `400 INVALID_TRIP_ID`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 TRIP_NOT_FOUND`, `409 INVALID_TRIP_STATE`, `500 INTERNAL_ERROR` |
| `POST` | `/v1/trips/:id/complete` | assigned `driver` | `200 OK` | `400 INVALID_TRIP_ID`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 TRIP_NOT_FOUND`, `409 INVALID_TRIP_STATE`, `503 REDIS_UNAVAILABLE`, `500 INTERNAL_ERROR` |
| `POST` | `/v1/ws/ticket` | `rider`, `driver` (`admin` → `403`) | `200 OK` (`{"ticket":"...","expires_in_s":30}`) | `401 UNAUTHORIZED`, `403 FORBIDDEN`, `503 REDIS_UNAVAILABLE`, `500 INTERNAL_ERROR` |
| `GET` | `/v1/ws?ticket=<t>` | Single-use ticket holder | `101 Switching Protocols` | `401 UNAUTHORIZED`, `503 REDIS_UNAVAILABLE` |
| `POST` | `/v1/trips/:id/cancel` | owning `rider` | `200 OK` | `400 INVALID_TRIP_ID`, `401 UNAUTHORIZED`, `403 FORBIDDEN`, `404 TRIP_NOT_FOUND`, `409 INVALID_TRIP_STATE`, `503 REDIS_UNAVAILABLE`, `500 INTERNAL_ERROR` |

### 18.3 Canonical Error Codes

All error responses use `{"error":{"code":"<CODE>","message":"<text>","request_id":"<uuidv4>"}}`.

- **Implemented in Phases 2–3:** `UNAUTHORIZED`, `FORBIDDEN`, `INVALID_REQUEST`, `VALIDATION_ERROR`, `BATCH_TOO_LARGE`, `VEHICLE_PLATE_EXISTS`, `DRIVER_NOT_FOUND`, `DRIVER_ON_TRIP`, `INVALID_STATUS`, `INVALID_DRIVER_ID`, `RATE_LIMITED`, `REDIS_UNAVAILABLE`, `INTERNAL_ERROR`.
- **Implemented in Phase 4 (Riders, Matching & Trips):** `RIDER_EMAIL_EXISTS`, `RIDER_NOT_FOUND`, `INVALID_RIDER_ID`, `INVALID_TRIP_ID`, `TRIP_NOT_FOUND`, `INVALID_TRIP_STATE`, `OFFER_EXPIRED`, `VERSION_CONFLICT`, `NO_DRIVER_FOUND`, `ACTIVE_TRIP_EXISTS`, `IDEMPOTENCY_KEY_REUSED`, `EPOCH_REBUILDING`, `LOAD_SHEDDED`, `REDIS_UNAVAILABLE`.
