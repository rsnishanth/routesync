# RouteSync — Open Questions & Risks (Resolved)

> **Status:** All v1 questions are **RESOLVED**. The decisions below are reflected in [architecture.md](file:///c:/dev/golang/RouteSync/docs/architecture.md) and [decisions.md](file:///c:/dev/golang/RouteSync/docs/decisions.md).

---

## 1. Product & Domain Decisions

### OQ-1: Explicit Driver Acceptance vs. Immediate Auto-Assignment — **RESOLVED**
- **Question:** Does "finds the nearest available drivers and assigns one" mean the driver must explicitly accept (`MATCHED -> ACCEPTED` with a 30 s timeout and re-match), or should the assignment be final/auto-accepted?
- **Decision:** **Explicit driver acceptance with a 30-second timeout.** A driver decline or timeout moves the trip back to `REQUESTED` and re-matches to the next candidate (appending the prior driver to `excluded_driver_ids`). If no eligible candidate remains, the trip transitions to `NO_DRIVER_FOUND`. See `ADR-011`.

### OQ-2: One Active Trip per Rider? — **RESOLVED**
- **Question:** Can a rider request multiple concurrent trips (e.g., booking for a friend/family member), or should a rider be limited to one active trip?
- **Decision:** **One active trip per rider**, enforced at the database layer by the partial unique index `uq_trips_active_rider` on `trips (rider_id) WHERE status IN ('REQUESTED', 'MATCHED', 'ACCEPTED', 'IN_PROGRESS')`. See `ADR-010`.

### OQ-3: Re-matching Behavior When `NO_DRIVER_FOUND` — **RESOLVED**
- **Question:** Should `POST /v1/trips` fail immediately with `NO_DRIVER_FOUND` when no drivers exist within max radius, or hold the trip in `REQUESTED` and poll/queue for arriving drivers?
- **Decision:** **Fail fast with `409 Conflict` (`NO_DRIVER_FOUND`)** after **one radius expansion** (`5 km`, then `10 km`). The rider can retry with a new `Idempotency-Key`. The `NO_DRIVER_FOUND` trip outcome is persisted (and stored with the `Idempotency-Key` response so retries of the same key return the exact same `409`). See `ADR-010` and `ADR-011`.

### OQ-4: Search Radius Tiers, Max Retries & Stale Driver TTL — **RESOLVED**
- **Question:** Are the placeholder tuning values appropriate for the simulated city and driver ping interval?
- **Decision:** Search radii are **5 km**, then **10 km** (one expansion, `COUNT 25` candidates per tier). Client location batches arrive every **1–3 s**. Stale-driver heartbeat TTL defaults to **15 s** (5× the max 3 s batch interval), and driver offer timeout is **30 s**. A background reconciliation job marks `AVAILABLE` drivers without a recent heartbeat as `OFFLINE` in PostgreSQL.

### OQ-5: Auto-Online on First Location Ping vs. Explicit Status Toggle — **RESOLVED**
- **Question:** When a driver goes `OFFLINE` (explicitly or via stale timeout) and later resumes sending GPS pings, should they automatically become `AVAILABLE`, or must they call a status toggle endpoint?
- **Decision:** **Explicit `AVAILABLE` / `OFFLINE` toggle** (`PUT /v1/drivers/:id/availability`). Location pings **never** change a driver's status. Pings from `ON_TRIP` drivers update position only and never re-enter `drivers:geo`.

---

## 2. Performance & Target Clarifications

### OQ-6: Exact Envelope for "Match Latency p95 < 100 ms" — **RESOLVED**
- **Question:** How should we reconcile `p95 < 100 ms` with a simultaneous 5,000-request burst on a single Docker Compose machine?
- **Decision:** Split into two separate verification profiles:
  1. **Steady-state latency SLA:** **p95 < 100 ms** at ~**150 match req/s**, **1,000 location updates/s**, and **500 concurrent WebSocket connections**.
  2. **Correctness stress test:** **5,000 concurrent match requests** with **zero double-bookings**. Latency is **measured and reported**, not gated, in this test.

### OQ-7: Location Ingestion Transport vs. 500 WebSocket Limit — **RESOLVED**
- **Question:** Should drivers send continuous location updates over HTTP or strictly over WebSockets?
- **Decision:** **HTTP `PUT /v1/drivers/location`, batched by the client every 1 to 3 s, is primary.** WebSocket uplink (`location.update`) is optional and **not required** to meet the stated targets. See `ADR-004`.

### OQ-8: Straight-Line (Haversine) Distance vs. Road-Network ETA — **RESOLVED**
- **Question:** Is straight-line distance from Redis `GEOSEARCH` sufficient, or is road-network routing / ETA required?
- **Decision:** **Straight-line (haversine) distance via Redis `GEOSEARCH`.** Road-network ETA routing is explicitly deferred past v1.

---

## 3. Operational, Security & Data Retention Decisions

### OQ-9: Authentication & Authorization Scope for v1 — **RESOLVED**
- **Question:** What auth mechanism is expected for REST and WebSocket endpoints in v1?
- **Decision:** **Short-lived HMAC-signed token per role (15 min expiry)** for REST endpoints. WebSocket connections **do not accept a raw user ID or long-lived token**: clients call a REST endpoint (`POST /v1/ws/ticket`) to obtain a **single-use short-lived ticket** and present it during the WS handshake. Implemented behind a `TokenVerifier` interface so JWT can replace HMAC tokens later with zero handler changes. See `ADR-007` and `ADR-017`.

### OQ-10: Driver Location History & Privacy / Retention — **RESOLVED**
- **Question:** Do we need persisted historical GPS breadcrumbs?
- **Decision:** **GPS history is not persisted in v1.** Only each driver's **last known position** is kept, **in Redis** (no `last_known_lat` / `last_known_lon` columns written to PostgreSQL). See `ADR-003`.

### OQ-11: Local Docker Compose Hardware Budget — **RESOLVED**
- **Question:** How should CPU/RAM limits be set on the local Docker Compose stack?
- **Decision:** **Explicit CPU and memory limits** are configured on every Docker Compose container (Go service, PostgreSQL, Redis) and recorded alongside every benchmark run.

### OQ-12: Cancellation Policy & Mid-Trip Cancels — **RESOLVED**
- **Question:** Can riders or drivers cancel during `IN_PROGRESS`, or only earlier?
- **Decision:** **Rider can cancel only while `REQUESTED` or `MATCHED`.** Once a trip enters **`IN_PROGRESS`, only `COMPLETED` is allowed** (no cancellations). The `ARRIVED` intermediate state is omitted from v1 to keep the lifecycle minimal. See `ADR-011`.

### OQ-13: Hot-Spot Contention & Load Shedding Threshold — **RESOLVED**
- **Question:** Under extreme saturation (e.g., DB pool exhausted or excessive request queue depth), how should the service respond?
- **Decision:** **Explicit load shedding returns `503 Service Unavailable`** (with `Retry-After`) when the PostgreSQL pool is saturated or the request queue depth passes a configured threshold. **Accepted assignments are never silently dropped.** See `ADR-012` and `ADR-015`.


---

## Addendum: Phase 2 defaults

All items below are **RESOLVED** for Phase 2 and beyond (superseding earlier placeholder values where noted).

### P2-1: `AUTH_HMAC_SECRET` & Token Format — **RESOLVED**
- **Decision:** `AUTH_HMAC_SECRET` is **required**, minimum **32 bytes**, loaded from the environment; startup fails if missing or shorter than 32 bytes. Tokens are **HMAC-SHA256**, valid for **15 minutes**, containing `role` (`rider` | `driver` | `admin`) and `sub` (subject ID) claims. Phase 2 implements token signing and verification only (`internal/auth`), with no token-issuing endpoint yet.
- **Rationale:** Failing fast on weak/missing secrets prevents running with predictable or empty signing keys. 15-minute expiry limits blast radius of leaked tokens while avoiding an external IdP in v1.

### P2-2: `STALE_DRIVER_TTL` & Reconciliation Interval — **RESOLVED**
- **Decision:** `STALE_DRIVER_TTL` defaults to **`30s`** and `RECONCILE_INTERVAL` defaults to **`10s`** (superseding earlier `15s` / `5s` placeholders).
- **Rationale:** With 1–3 s client location batches, a 30 s TTL tolerates transient mobile packet loss and brief tunnel/elevator drops without falsely marking active drivers `OFFLINE`, while a 10 s reconciliation tick keeps PostgreSQL and Redis aligned with low query overhead.

### P2-3: Driver Location Rate Limit — **RESOLVED**
- **Decision:** Per-driver limit defaults to **2 requests/sec** with **burst 5** (`LOCATION_RATE_LIMIT_RPS=2`, `LOCATION_RATE_LIMIT_BURST=5`, superseding earlier burst `4`). Exceeding the limit returns **`429 Too Many Requests`** using the standard error body.
- **Rationale:** Accommodates 1–3 s client batching plus brief mobile catch-up bursts after reconnects without letting a malfunctioning client saturate Redis or the ingest queue.

### P2-4: Standard Error Body & Request ID Middleware — **RESOLVED**
- **Decision:** All API errors use the JSON envelope `{"error":{"code":"<CODE>","message":"<text>","request_id":"<id>"}}`. Global middleware **always generates a UUIDv4 server-side**, ignores any client-supplied `X-Request-ID` (never echoing it), sets `X-Request-ID` on every response, and injects it into error bodies and structured logs.
- **Rationale:** Gives clients and operators a single predictable error contract and end-to-end correlation between HTTP responses and `log/slog` entries without adding distributed tracing infrastructure.

### P2-5: Separate Metrics Listener (`METRICS_PORT`) — **RESOLVED**
- **Decision:** Serve `/metrics` on a separate HTTP listener configured by `METRICS_PORT` (default **`9090`**). Phase 2 adds only the config key and listener scaffold; actual Prometheus metrics are registered in a later phase.
- **Rationale:** Keeps observability traffic isolated from the public API port (`HTTP_PORT`), making it trivial to restrict scraper access via network policy and preventing metric scrapes from competing with API routing.

### P2-6: Driver Resource Access Policy & `admin` Role — **RESOLVED**
- **Decision:** `admin` can create drivers and read/change any driver's availability. `driver` can read/change only their own (`sub == :id`). `rider` cannot access driver endpoints (`403 FORBIDDEN`). See `ADR-025`.

### P2-7: Strict Uppercase Status Values — **RESOLVED**
- **Decision:** `PUT /v1/drivers/:id/availability` requires exact uppercase `"AVAILABLE"` or `"OFFLINE"`. Any other value (including lowercase or whitespace-padded strings) returns `400 INVALID_STATUS`. See `ADR-026`.

### P2-8: Database Timeout Config Keys — **RESOLVED**
- **Decision:** Expose `DB_QUERY_TIMEOUT` (default `500ms`) and `DB_CONNECT_TIMEOUT` (default `5s`). The proposed `150ms` `pgxpool` acquire cap is deferred to the Phase 3 decision list.

---

## Addendum: Phase 3 defaults

All items below are **RESOLVED** for Phase 3 and beyond (superseding earlier placeholder values in `architecture.md` and `decisions.md` where noted).

### P3-1: Location Batch Limit (`LOCATION_MAX_BATCH`) — **RESOLVED**
- **Decision:** Max **50** updates per `PUT /v1/drivers/location` request (configured via `LOCATION_MAX_BATCH`, default `50`). Larger batches return `400 BATCH_TOO_LARGE` using the standard error body.
- **Rationale:** Covers typical 1–3 s client batching plus short offline catch-up queues while bounding per-request validation and Lua execution work.

### P3-2: Invalid Point & Out-of-Order Timestamp Policy — **RESOLVED**
- **Decision:** Payload is a bare JSON array of `{"lat","lng","ts"}` objects (`ts` in RFC 3339 format, device time). Any malformed point (`lat` outside `[-90, 90]`, `lng` outside `[-180, 180]`, missing required field, bad timestamp) or empty array rejects the **entire batch** with `400 VALIDATION_ERROR` and performs **no Redis writes**. Out-of-order timestamps (`ts` strictly older than the driver's last-accepted `ts`) are **not** errors; they are dropped and counted. No past-skew rejection is applied so out-of-order points are reliably classified and counted; freshness is always measured using server ingestion time in `drivers:seen`.
- **Rationale:** All-or-nothing validation prevents partial corruption from buggy clients, while dropping out-of-order packets avoids failing legitimate mobile uploads after network reordering.

### P3-3: Synchronous `202` Response Body (Option A) — **RESOLVED**
- **Decision:** `PUT /v1/drivers/location` returns `202 Accepted` with `{"accepted": n, "dropped_out_of_order": m}` computed synchronously by a single Redis Lua script call per request (deferring the async coalescing micro-batcher from `ADR-004` until Phase 6 load tests show it is needed). See `ADR-029`.
- **Rationale:** An asynchronous fire-and-forget queue cannot return accurate `dropped_out_of_order` counts against Redis's stored `last_ts`. Synchronous Lua evaluation per HTTP batch is simpler, guarantees exact counts, and avoids losing buffered pings on crash.

### P3-4: Cold-Start Epoch & `ON_TRIP` Guard Set Hydration — **RESOLVED**
- **Decision:** Use the fixed Redis key `routesync:epoch`. On cold start, if `routesync:epoch` is missing, set it to a new UUIDv4 (`SET ... NX`). Before `/readyz` returns `200`, load all `ON_TRIP` drivers from PostgreSQL (`drivers` table) into the Redis guard set (`drivers:on_trip`). On runtime epoch mismatch in Lua, trigger a singleflight rebuild (clear `drivers:geo`, `drivers:seen`, `drivers:last_ts`, `drivers:on_trip`; re-hydrate `ON_TRIP` from PostgreSQL; set a new UUIDv4 `routesync:epoch`) and retry the write once. See `ADR-028`.
- **Rationale:** Ensures Redis loss/flush is detected immediately and busy drivers can never leak into `drivers:geo` after a restart or flush.

### P3-5: Reconciler Behavior — **RESOLVED**
- **Decision:** Runs every `RECONCILE_INTERVAL` (`10s`), started from `main` and stopped via the root context on shutdown. In each tick it evicts stale `drivers:seen` entries (older than `STALE_DRIVER_TTL`, `30s`) from `drivers:geo` and `drivers:seen` for non-`ON_TRIP` drivers, then scans PostgreSQL `AVAILABLE` drivers in batches of **500** ordered by `last_seen_at` (`NULLS FIRST`). Active drivers present in `drivers:geo` with a fresh `drivers:seen` score have their `last_seen_at` updated in PostgreSQL (no GPS coordinates ever written to PG). Drivers missing from `drivers:geo` whose `COALESCE(last_seen_at, updated_at)` is older than `STALE_DRIVER_TTL` (`30s`) are marked `OFFLINE` in PostgreSQL with `WHERE availability_status = 'AVAILABLE' AND active_trip_id IS NULL`. `ON_TRIP` drivers are never modified.
- **Rationale:** Keeps PostgreSQL and Redis converged even after transient Redis failures or silent disconnects, bounds query size to 500 rows per batch, and guarantees concurrent trip assignments are never clobbered.

### P3-6: Availability Toggle Redis Sync & Failure Policy — **RESOLVED**
- **Decision:** `PUT /v1/drivers/:id/availability` commits PostgreSQL **first**, then updates Redis (`OFFLINE` removes from `drivers:geo`, `drivers:seen`, `drivers:on_trip`; `AVAILABLE` removes from `drivers:on_trip` and records server timestamp in `drivers:seen` without adding unlocated coordinates to `drivers:geo`). If the Redis update fails, return `503 Service Unavailable` with the standard error body (`REDIS_UNAVAILABLE`). The PostgreSQL change remains committed, the reconciler corrects drift, and retrying the request is safe and idempotent. See `ADR-027`.
- **Rationale:** Preserves PostgreSQL as the sole source of truth without requiring distributed transactions, gives callers explicit visibility into degraded cache state, and makes retries safe.

### P3-7: Per-Driver Rate Limiter Mounting & Eviction — **RESOLVED**
- **Decision:** Mount the in-memory token-bucket rate limiter on `PUT /v1/drivers/location`, keyed by the authenticated driver ID (`claims.Subject`). Run a background eviction loop every **5 minutes** (removing entries idle > 10 minutes), stopped via the root context on shutdown.
- **Rationale:** Isolates abusive or looping driver clients before touching Redis and keeps limiter memory bounded to active drivers.

### P3-8: `pgxpool` Acquire Cap (`150 ms`) — **DEFERRED**
- **Decision:** The proposed `150 ms` `pgxpool` acquire cap remains **DEFERRED** and is **not** implemented in Phase 3.
- **Rationale:** No evidence of pool contention exists before matching load tests (Phases 4–6); premature acquire caps risk false `503`s during normal bursts.

### P3-9: Redis Operation Timeout (`REDIS_OP_TIMEOUT`) — **RESOLVED**
- **Decision:** Every Redis call uses a context timeout configured via `REDIS_OP_TIMEOUT` (default `50ms`, matching `architecture.md` §12).
- **Rationale:** Prevents stalled Redis calls from pinning request goroutines or delaying shutdown, consistent with `DB_QUERY_TIMEOUT`.

---

## Addendum: Phase 4 defaults

All items below are **RESOLVED** for Phase 4 and beyond (superseding earlier placeholder values where noted).

### P4-1: Matching Radii & Candidate Count — **RESOLVED**
- **Decision:** `MATCH_RADIUS_KM=5`, `MATCH_RADIUS_EXPANDED_KM=10` (one expansion, then `409 NO_DRIVER_FOUND`), `MATCH_CANDIDATE_COUNT=25` per `GEOSEARCH`.
- **Rationale:** Keeps spatial queries bounded and predictable while giving dense urban areas up to 25 nearest candidates per tier before expanding once.

### P4-2: Offer TTL, Max Match Attempts & Offer Reaper — **RESOLVED**
- **Decision:** `OFFER_TTL=30s`, `MAX_MATCH_ATTEMPTS=3` per trip (after that, `NO_DRIVER_FOUND`), and `OFFER_REAPER_INTERVAL=5s`. Offer expiry is enforced strictly inside the SQL `UPDATE ... WHERE` clause (`offer_expires_at > NOW()` for accept vs `offer_expires_at <= NOW()` for reaper), never in application code.
- **Rationale:** Gives drivers a fair window to respond without stranding riders, eliminates race conditions between late accept and timeout expiry, and keeps reaper overhead small.

### P4-3: Load Shedding (`MAX_INFLIGHT_MATCHES`) — **RESOLVED**
- **Decision:** Bounded semaphore of `MAX_INFLIGHT_MATCHES=200` on `POST /v1/trips`. Requests exceeding the limit fail fast with `503 Service Unavailable` (`LOAD_SHEDDED`) and `Retry-After: 1` using the standard error body.
- **Rationale:** Caps concurrent matching work before connection pool exhaustion while guaranteeing accepted assignments finish deterministically and are never silently dropped.

### P4-4: Idempotency (`IDEMPOTENCY_TTL`) — **RESOLVED**
- **Decision:** `IDEMPOTENCY_TTL=24h`. Same `(rider_id, Idempotency-Key)` and request hash replays the stored HTTP status and JSON body (`Idempotency-Replayed: true`). Same key with a different request hash returns `422 IDEMPOTENCY_KEY_REUSED`. Hourly background cleanup deletes expired rows (`expires_at < NOW()`).
- **Rationale:** Protects against client retries on network timeouts (including `409 NO_DRIVER_FOUND`) without unbounded table growth.

### P4-5: Endpoint Roles & API Shapes — **RESOLVED**
- **Decision:**
  - `POST /v1/riders`: `admin` only.
  - `GET /v1/riders/:id`: `admin` or the rider themself (`sub == :id`).
  - `POST /v1/trips`: `rider` only (mandatory `Idempotency-Key` header, body fields `pickup_lat`, `pickup_lng`, optional `dropoff_lat`, `dropoff_lng`, mapped to `pickup_lon`/`dropoff_lon` in the store layer).
  - `GET /v1/trips/:id`: `admin` (any trip), or `rider`/`driver` if party to the trip.
  - `GET /v1/trips/active`: `rider` or `driver` (their own active trip).
  - `POST /v1/trips/:id/accept`, `/decline`, `/start`, `/complete`: assigned `driver` only.
  - `POST /v1/trips/:id/cancel`: owning `rider` only (allowed in `REQUESTED` or `MATCHED`).
  - Transition endpoints take **no `version` field** in v1; SQL `WHERE` enforces status, actor, and `offer_expires_at`, while `version` still increments on every transition and is written to `trip_events`.
- **Rationale:** Least-privilege RBAC aligned with `ADR-025`, simpler v1 client contract for transitions, and consistent `lng` naming across API endpoints.

### P4-6: Redis Keys & Sync Policy (Claim, Decline, Cancel, Complete, Timeout) — **RESOLVED**
- **Decision:** Phase 4 uses `drivers:geo`, `drivers:seen`, `drivers:available`, `drivers:on_trip`, `drivers:last_ts`, and `routesync:epoch` (no `driver:{id}` hash in Phase 4).
  - On **claim**: `SADD drivers:on_trip`, `SREM drivers:available`, `ZREM drivers:geo`.
  - On **decline**, **rider cancel from `MATCHED`**, or **complete**: `SREM drivers:on_trip`, `SADD drivers:available`. The driver re-enters `drivers:geo` only on their next location ping (clients should send a ping upon returning to available).
  - On **offer timeout**: driver becomes `OFFLINE` in PG; Redis executes `SREM drivers:on_trip`, `SREM drivers:available`, `ZREM drivers:geo`, `ZREM drivers:seen`.
  - Redis updates run after the PostgreSQL commit using the Phase 3 `503 REDIS_UNAVAILABLE` policy; the reconciler repairs drift.
- **Rationale:** Avoids stale `drivers:geo` coordinates after a trip and preserves PostgreSQL as sole source of truth without distributed transactions.

### P4-7: Epoch Check on Matching — **RESOLVED**
- **Decision:** `POST /v1/trips` checks `routesync:epoch` inside the candidate-discovery Lua script. On mismatch, it runs the singleflight epoch rebuild once and continues; if the rebuild fails, return `503 EPOCH_REBUILDING`. `drivers:available` is not cleared on rebuild (PostgreSQL re-checks `availability_status = 'AVAILABLE'` in the claim CTE). Because rebuild clears `drivers:geo`, a match immediately after `DEL routesync:epoch` returns `409 NO_DRIVER_FOUND` until a driver sends a fresh ping.
- **Rationale:** Guarantees untrusted geo data is never used for matching while preventing `ON_TRIP` leaks during rebuilds.

### P4-8: `pgxpool` Acquire Cap (`150 ms`) — **DEFERRED**
- **Decision:** Still **DEFERRED**; not implemented in Phase 4.

### P4-9: No Schema Migration Required — **RESOLVED**
- **Decision:** `migrations/000001_init_schema.up.sql` already contains every table, column, constraint, and index required for Phase 4. No migration is added or edited.

---

## Addendum: Phase 5 defaults

All items below are **RESOLVED** for Phase 5 and beyond (superseding earlier placeholder values in `architecture.md` §7 and `ADR-006`/`ADR-007` where noted).

### P5-1: Single-Use WebSocket Ticket — **RESOLVED**
- **Decision:** `POST /v1/ws/ticket` (`rider` or `driver` only; `admin` returns `403 FORBIDDEN`) generates a CSPRNG ticket, stores Redis key `ws:ticket:<ticket>` with value `{"role":"rider|driver","user_id":"<uuid>"}` and TTL `WS_TICKET_TTL=30s`. `GET /v1/ws?ticket=<t>` redeems atomically via `GETDEL ws:ticket:<ticket>`. Missing, expired, or reused tickets return `401 UNAUTHORIZED` before upgrade. Ticket values and tokens are never logged.
- **Rationale:** Avoids putting long-lived bearer tokens in query strings and prevents replay attacks with a single atomic Redis command.

### P5-2: Envelope & Per-Role Event Fields — **RESOLVED**
- **Decision:** Envelope is `{"type":"trip.event","trip_id","trip_version","status","occurred_at"}` plus role-filtered fields (replacing `trip.state_changed`):
  - **Rider receives:** `driver_id` (when assigned), `pickup_distance_m`, `offer_expires_at` (when `MATCHED`), `cancel_reason` (when `CANCELLED`). Never pickup/dropoff coordinates, `excluded_driver_ids`, `idempotency_key`, or `match_attempts`.
  - **Driver receives:** `pickup_lat`, `pickup_lng`, `dropoff_lat`, `dropoff_lng`, `pickup_distance_m`, `offer_expires_at` (when `MATCHED`). Never `rider_id`, `excluded_driver_ids`, `idempotency_key`, or `cancel_reason`.
  - **Admin:** no WebSocket in v1.
- **Rationale:** Minimizes data exposure per role while delivering every field needed to render the rider and driver views.

### P5-3: Recipient Resolution & Payload Fallbacks — **RESOLVED**
- **Decision:** The outbox dispatcher `JOIN`s `trip_events` with `trips` on `trip_id`. Each event is routed strictly to the trip's rider and assigned driver. For `decline`, `timeout`, and `cancel` events where `trips.driver_id` may be cleared, the dispatcher falls back to `payload.declined_driver_id`, `payload.timed_out_driver_id`, or `payload.released_driver_id`.
- **Rationale:** Keeps `trip_events` unchanged (no schema migration) while ensuring previously assigned drivers still receive their decline/timeout/cancel transition notification.

### P5-4: Hub, Backpressure & Heartbeats — **RESOLVED**
- **Decision:** Use `github.com/coder/websocket`. Single-instance in-process `Hub` mapping `UserKey{Role, ID}` → connections (`sync.RWMutex`, safe `connID` unregister). Each connection has a bounded outbound channel (`WS_SEND_BUFFER=64`) and a dedicated writer goroutine. When a buffer is full, close that connection with code **`1013` (Try Again Later)** without blocking the dispatcher (replacing the prior drop-at-32 rule for `trip.driver_location`, which is out of scope for Phase 5). Server sends pings every `WS_PING_INTERVAL=20s` and closes connections missing a pong for `WS_PONG_TIMEOUT=30s`.
- **Rationale:** Isolates slow or dead sockets cleanly with bounded memory and keeps the outbox dispatcher non-blocking.

### P5-5: Outbox Dispatcher & Option C Marking — **RESOLVED**
- **Decision:** Poll `trip_events WHERE dispatched_at IS NULL ORDER BY created_at ASC, id ASC LIMIT OUTBOX_BATCH` (`OUTBOX_BATCH=100`) every `OUTBOX_POLL_INTERVAL=200ms` (nudge channel noted as a future optimization). For each event, push non-blockingly to every live recipient, then mark `dispatched_at` via conditional `UPDATE trip_events SET dispatched_at = NOW() WHERE id = $1 AND dispatched_at IS NULL`. Mark dispatched when all live recipients were enqueued or when no recipient is live (Option C). A failed enqueue closes that slow socket with `1013`, leaving the client to resync on reconnect. Offline recipients are not replayed over WebSocket; they resync via `GET /v1/trips/active` or `GET /v1/trips/:id`.
- **Rationale:** Prevents permanently offline events from head-of-line blocking the outbox for live users and keeps Invariant 5 (`undispatched = 0`) achievable while preserving at-least-once delivery for connected clients.

### P5-6: Graceful Shutdown & Out-of-Scope Items — **RESOLVED**
- **Decision:** On `SIGTERM`/`SIGINT`, send close frame `1001 Going Away` to all sockets and drain background workers (outbox dispatcher, reconciler, reaper, cleanup, eviction) within `SHUTDOWN_TIMEOUT`. Deferred/out of scope in Phase 5: live `trip.driver_location` push, Redis Pub/Sub, multi-instance fan-out, admin WebSocket, WS replay, and Prometheus metrics registration.

---

## Addendum: Phase 6 defaults

All items below are **RESOLVED** for Phase 6 and beyond (superseding earlier placeholders where noted).

### P6-1: Prometheus Metrics & Cardinality Rules — **RESOLVED**
- **Decision:** Use `github.com/prometheus/client_golang` with a dedicated registry served on `METRICS_PORT` (`9090`) at `/metrics` **only** (no `pprof` or debug endpoints). All application metrics use the `routesync_` prefix, plus standard Go runtime and process collectors (`go_goroutines`, heap, GC, process stats). Canonical metric set (no duplicate aliases; `routesync_ws_dropped_ephemeral_total` dropped because live `trip.driver_location` push is out of scope in v1):
  - `routesync_match_duration_seconds` (histogram, label `result`: `matched|no_driver|rejected_inflight|error`; buckets `0.005, 0.01, 0.02, 0.035, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1.0`)
  - `routesync_match_total{result}` (`matched`, `no_driver`, `rejected_inflight`, `error`)
  - `routesync_claim_failures_total{reason}` (`all_busy_or_locked`, `invariant_violation`, `pool_timeout`, `redis_error`, `epoch_rebuilding`, `load_shed`, `active_rider_conflict`, `error`)
  - `routesync_location_updates_total{result}` (`accepted`, `out_of_order`, `rejected`)
  - `routesync_location_batch_size` (histogram; buckets `1, 2, 5, 10, 20, 35, 50`)
  - `routesync_offers_pending` (gauge)
  - `routesync_offer_outcomes_total{outcome}` (`accepted`, `declined`, `timeout`, `cancelled`)
  - `routesync_ws_connections` (gauge)
  - `routesync_ws_closed_total{code}` (`1001`, `1013`, `1011`, `normal`)
  - `routesync_ws_dispatch_lag_seconds` (histogram)
  - `routesync_outbox_pending` (gauge)
  - `routesync_outbox_dispatch_total{result}` (`dispatched`, `error`)
  - `routesync_stale_reconciled_total{outcome}` (`marked_offline`, `skipped`)
  - `routesync_epoch_rebuilds_total{reason}` (`missing`, `changed`)
  - `routesync_idempotency_replays_total{status}` (`201`, `409`, `422`)
  - `routesync_ratelimit_rejections_total` (counter)
  - `routesync_db_pool_acquire_timeouts_total` (counter)
- **Rationale:** Bounded label cardinality (never `driver_id`, `trip_id`, or `rider_id`) keeps memory predictable in Prometheus and avoids duplicate counters for the same event. `result` on `routesync_match_duration_seconds` lets dashboards inspect both overall and per-outcome latency without separate histograms.

### P6-2: Pool Acquire Cap (`POOL_ACQUIRE_TIMEOUT`) — **RESOLVED**
- **Decision:** Enforce `POOL_ACQUIRE_TIMEOUT=150ms` (referenced to `architecture.md` §12) as a `context.WithTimeout` deadline strictly around `pgxpool.Pool.Acquire`. Only when `pool.Acquire` itself returns `context.DeadlineExceeded` is the error classified as a pool acquire timeout: it returns HTTP `503 Service Unavailable` with the standard error body (`POOL_TIMEOUT`), sets `Retry-After: 1`, and increments `routesync_db_pool_acquire_timeouts_total`. Query execution timeouts (`DB_QUERY_TIMEOUT=500ms`) keep their existing behavior and **must not** increment that counter. No other timeout config keys are added.
- **Rationale:** `pgxpool.Config` has no built-in `AcquireTimeout` field; scoping a context deadline strictly around `Acquire` cleanly separates connection-pool saturation from slow SQL execution.

### P6-3: Phase 6 Gating Load Profiles (T1–T7) — **RESOLVED**
- **Decision:** Short gating profiles are used for Phase 6 verification; the original 10-minute / 30-minute soak durations remain planned as a later final run (not dropped targets). `T3b`–`T3d` (idempotency, offer timeout, mid-claim `SIGKILL`) are marked `DEFERRED` (not dropped).
  - **T1 (Location ingest):** 1,000 updates/s for 60 s across 500 `AVAILABLE` drivers (batch size 2, 1 req/s/driver, 5% out-of-order) + 1 abusive driver exceeding rate limit. Pass: 0% `5xx`, non-abusive `202` rate = 100%, abusive driver gets `429`. Report p50/p95/p99, error rate, and 202/429/503 counts.
  - **T2 (Steady-state match):** 150 match req/s + 1,000 updates/s + 500 open WebSockets for 5 min (2,000 drivers, 2,000 riders, matched trips cycled promptly). Gate: match **p95 < 100 ms**, SQL Invariants 1, 3, 4 = 0 rows.
  - **T3 (Contention burst):** 5,000 concurrent `POST /v1/trips` requests (5,000 unique riders vs 500 hot-spot drivers, `sync.WaitGroup` barrier). Gate: SQL Invariants 1, 3, 4 = 0 rows, zero unhandled `500`s. Latency reported only.
  - **T4 (WS fan-out):** 500 WebSocket connections (250 riders + 250 drivers) via single-use tickets; 250 matches delivering 1 event per connection (500 total). Gate: 500/500 received within 10 s.
  - **T5 (Redis outage & epoch rebuild):** Under steady load with active `ON_TRIP` drivers, run `docker compose stop redis` (confirm `503`s), `docker compose start redis` (confirm recovery), then `DEL routesync:epoch` (since AOF preserves it across restart) and confirm `routesync_epoch_rebuilds_total` increments, `ON_TRIP` guards survive, and SQL Invariants 1, 3, 4 = 0 rows.
  - **T6 (Postgres pause mid-claim):** During a concurrent claim burst (200 concurrent matches vs 200 drivers), `docker compose pause postgres` for 3 s, then `unpause`. Gate: `/readyz` recovers to `200`, SQL Invariants 1, 3, 4 = 0 rows (no inconsistent driver rows).
  - **T7 (SIGTERM under load):** With steady load + 100 open WebSockets against the containerized service, record `go_goroutines` from `:9090/metrics` before load and after clients disconnect (before exit), then send `SIGTERM`. Gate: all 100 sockets receive close frame `1001`, process exits with code `0` within `SHUTDOWN_TIMEOUT` (15 s).
- **Rationale:** Matches the Phase 6 prompt's gating suite while preserving long-duration soaks and `SIGKILL` drills as explicit follow-ups. Stale-driver reconciliation remains verified by the Phase 3 integration test suite.

### P6-4: Load Harness & Reproducible Test Rig — **RESOLVED**
- **Decision:** Run RouteSync, PostgreSQL, and Redis in Docker Compose with pinned resource limits (`routesync`: `2.0` CPUs / `512M`; `postgres`: `1.0` CPU / `512M`; `redis`: `0.5` CPU / `256M`; `stop_grace_period: 20s`). Run the Go load generator (`cmd/loadtest`) on the host so it does not compete inside the `routesync` cgroup. Chaos drills live in `scripts/chaos` using `docker compose stop`/`start`/`pause`/`unpause`. Every benchmark run records host CPU, RAM, OS, Docker version, and Go version, noting that running on a shared host affects absolute latency.
- **Rationale:** Cross-platform Go tooling works identically on Windows and Linux without external tools (`k6`, `wrk`, `vegeta`) or hardcoded paths, and host-side load generation avoids conflating client CPU limits with server capacity.
