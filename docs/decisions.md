# RouteSync — Architecture Decision Records (ADRs)

Each record captures the context, chosen decision, alternatives rejected (and why), and trade-offs for a significant design choice in [architecture.md](file:///c:/dev/golang/RouteSync/docs/architecture.md).

---

## ADR-001: PostgreSQL as the Sole Authority for Matching ("Redis Suggests, PostgreSQL Decides")

- **Status:** Accepted
- **Context:** RouteSync needs fast nearest-driver lookups *and* mathematically guaranteed zero double-bookings under 5,000 concurrent match requests, crashes, retries, and future horizontal scaling. Redis and PostgreSQL cannot share an ACID transaction without slow, fragile two-phase commit (2PC).
- **Decision:** Use Redis strictly as an advisory spatial index and telemetry cache. PostgreSQL alone commits driver assignments and trip state transitions.
- **Alternatives Considered:**
  - *Redis-only assignment with async DB write-back:* Rejected. Redis failover, restart, or memory eviction can lose assignments and silently cause double-bookings; violates the requirement for a provable SQL invariant.
  - *Distributed lock (`Redlock` / Redis `SET NX PX`) guarding Postgres writes:* Rejected. Splits correctness across two systems and suffers lease-expiry races (GC pauses or network delays allow a second worker to acquire the lock while the first still commits).
  - *In-process Go `sync.Mutex`:* Rejected. Breaks immediately when scaling beyond 1 instance, during rolling restarts, or if anything writes to the DB directly.
- **Consequences:**
  - **+** Zero double-bookings guaranteed even if Redis is stale, flushed, or completely inconsistent.
  - **+** Zero code changes to correctness logic when scaling horizontally from 1 to N Go instances.
  - **−** Every match attempt pays one PostgreSQL transaction (~5–15 ms local RTT budget).
  - **−** Requires best-effort Redis sync post-commit plus stale/epoch reconciliation.

---

## ADR-002: Double-Booking Prevention via Partial Unique Index + Single-CTE `FOR UPDATE SKIP LOCKED`

- **Status:** Accepted
- **Context:** Under heavy contention (e.g., 5,000 simultaneous requests targeting the same neighborhood), naive row locking collapses tail latency and exhausts the DB connection pool. Meanwhile, application-level checks (`SELECT` then `INSERT`) are vulnerable to check-then-act races.
- **Decision:** Combine two PostgreSQL mechanisms:
  1. **Hot-path concurrency:** A single-statement data-modifying CTE that selects the nearest `AVAILABLE` driver from Redis's ordered candidate list using `FOR UPDATE OF d SKIP LOCKED`, updates `drivers`, inserts `trips` (with `offer_expires_at = NOW() + 30s`), inserts `trip_events`, and inserts `idempotency_keys` in **one SQL round-trip**.
  2. **Storage-level safety net:** Partial unique index `uq_trips_active_driver ON trips (driver_id) WHERE status IN ('MATCHED', 'ACCEPTED', 'IN_PROGRESS')`.
- **Alternatives Considered:**
  - *`SELECT ... FOR UPDATE` (without `SKIP LOCKED`):* Rejected. Serializes all competing requests head-of-line behind the single closest driver, exhausting `pgxpool` and destroying p95 latency.
  - *Partial unique index alone (optimistic insert + catch `23505` retry loop):* Rejected as the *primary* contention mechanism. Under 5,000 concurrent requests, hundreds of aborted transactions per second cause heavy WAL churn, wasted round-trips, and high retry latency. Still retained as the unbreakable safety net.
  - *`SERIALIZABLE` isolation level:* Rejected. Adds frequent `40001` serialization failures requiring full-transaction retries under hot-spot contention.
  - *Redis soft-claim pre-filter (`SET claim:{id} NX PX`):* Deferred (not needed in v1). Adds extra lock state to manage.
- **Consequences:**
  - **+** Competing requests immediately grab `D1, D2, D3...` in parallel with zero lock waiting and zero deadlocks (at most 1 driver row locked per statement).
  - **+** Even a bug or manual SQL edit corrupting `drivers.availability_status` cannot cause a double-booking because `uq_trips_active_driver` rejects it.
  - **−** Requires a `DEFERRABLE INITIALLY DEFERRED` FK on `drivers.active_trip_id` to allow clean single-transaction creation of the circular reference.

---

## ADR-003: Hot Driver Locations in Redis Only — No GPS History in v1

- **Status:** Accepted
- **Context:** RouteSync must sustain 1,000 driver location updates/sec while keeping steady-state match latency p95 < 100 ms on a resource-limited Docker Compose stack. No requirement demands historical GPS breadcrumbs in v1.
- **Decision:** Keep only each driver's **last known position** in Redis (`drivers:geo`, `drivers:heartbeat`, `driver:{id}`). **Do not persist GPS coordinates or history to PostgreSQL** in v1 (PostgreSQL stores only `last_seen_at` heartbeat timestamp during reconciliation).
- **Alternatives Considered:**
  - *PostgreSQL + PostGIS (write every ping to PG):* Rejected. 1,000 updates/sec on a GiST-indexed table causes heavy dead tuples, page splits, WAL amplification, and autovacuum pressure that directly degrades match latency.
  - *Snapshotting `last_known_lat/lon` into PostgreSQL on status transitions:* Removed to strictly honor the decision that last known position lives solely in Redis and avoid unused columns.
  - *In-memory Go R-tree / map:* Rejected. Breaks horizontal scaling and loses positions on every Go restart.
- **Consequences:**
  - **+** Isolates high-churn ephemeral writes completely from PostgreSQL matching transactions.
  - **+** Tiny memory footprint (~2.5 MB raw in Redis for 5,000 drivers).
  - **−** Historical GPS routes cannot be replayed in v1 (add an async partitioned `trip_locations` table later if required).
  - **−** Loss of Redis clears last known positions until fresh pings arrive.

---

## ADR-004: Client-Batched HTTP `PUT /v1/drivers/location` with Coalescing Micro-Batcher

- **Status:** Accepted
- **Context:** 1,000 location updates/sec at a realistic mobile cadence implies far more active drivers than the 500 concurrent WebSocket target.
- **Decision:** Use **HTTP `PUT /v1/drivers/location`**, batched by the client every **1 to 3 seconds**, as the primary ingestion path (returns `202 Accepted`). Server feeds updates into a bounded Go channel (4,096 slots) and micro-batching workers (flush every 15 ms or 100 items, coalescing duplicates per `driver_id` via pipelined Redis Lua). Queue overflow returns **`503 Service Unavailable`**. WebSocket `location.update` uplink is optional and not required for targets.
- **Alternatives Considered:**
  - *WebSocket-only ingestion:* Rejected. Couples driver fleet size to the 500-WS target and forces unrealistically high per-driver update frequencies (2–4 Hz).
  - *Direct synchronous Redis call per HTTP request:* Viable at 1,000/s, but rejected in favor of a bounded micro-batcher because it bounds memory under overload, coalesces noisy bursts, and cuts Redis round-trips by ~10×.
- **Consequences:**
  - **+** Location throughput scales independently of WebSocket connection limits.
  - **+** Explicit `503` backpressure prevents unbounded heap growth during Redis stalls.
  - **−** Up to 15 ms of unflushed pings are lost on abrupt `SIGKILL` (acceptable for ephemeral telemetry).

---

## ADR-005: Heartbeat Sorted Set + Two-Layer Stale-Driver Eviction

- **Status:** Accepted
- **Context:** Drivers abruptly lose signal or close their app. Assigning stale drivers causes phantom matches, while phone clocks may drift by minutes.
- **Decision:** Score every online driver in Redis `drivers:heartbeat` using **server ingestion time** (`server_now_ms`). Enforce a **15 s** stale TTL (5× the max 3 s client batch interval) using both: (1) a 5-second background reconciler (see ADR-013), and (2) lazy read-time filtering inside the matcher's Redis Lua script. Never evict `ON_TRIP` drivers from trips on stale heartbeat — emit a `trip.driver_stale` warning instead.
- **Alternatives Considered:**
  - *Per-key Redis TTL (`EXPIRE`) + keyspace notifications:* Rejected. Redis cannot expire individual members of a GEO/Sorted Set, and keyspace Pub/Sub drops events on disconnect.
  - *Trusting `client_ts` for staleness:* Rejected. Skewed device clocks make stale drivers look fresh or fresh drivers look stale. (`client_ts` is bounded and used only to drop out-of-order packets.)
  - *Sweeper-only (no read-time check):* Rejected. Between sweeper ticks, stale drivers could still be offered to riders.
- **Consequences:**
  - **+** Deterministic, crash-safe eviction unaffected by client clock skew.
  - **+** Stale drivers cannot be matched even if the background reconciler lags.
  - **−** Minor extra in-memory `ZSCORE` calls inside matching Lua (≤ 25 candidates).

---

## ADR-006: Combined `trip_events` Audit Log & Transactional Outbox (No Kafka/RabbitMQ in v1)

- **Status:** Accepted
- **Context:** If the Go process crashes after committing a trip transition in PostgreSQL but before writing to a WebSocket, clients silently miss the state change. Running Kafka/RabbitMQ solely to notify 500 WebSocket clients in a single-instance Docker Compose setup adds major operational weight for no v1 requirement.
- **Decision:** Include a nullable `dispatched_at TIMESTAMPTZ` column on `trip_events` with a partial index `WHERE dispatched_at IS NULL`. An in-process dispatcher polls undispatched rows every 50 ms (plus a non-blocking post-commit nudge channel), delivers to the WS Hub, and stamps `dispatched_at = NOW()`.
- **Alternatives Considered:**
  - *Fire-and-forget WS push after `COMMIT`:* Rejected. Crashes lose committed state updates silently.
  - *Kafka / RabbitMQ / NATS JetStream:* Rejected for v1. Introduces a new stateful infrastructure service without multiple downstream consumers or massive replay throughput requirements.
  - *PostgreSQL `LISTEN/NOTIFY` only:* Rejected as sole mechanism because notifications are ephemeral (lost if the listener restarts).
- **Consequences:**
  - **+** Zero new infrastructure; atomic commit with every trip transition; crash-safe at-least-once delivery.
  - **+** Seamless v2 path (`FOR UPDATE SKIP LOCKED` polling + Redis Pub/Sub).
  - **−** Clients must deduplicate at-least-once deliveries using `event_id` / `trip_version`.

---

## ADR-007: `coder/websocket`, REST Mutations & Priority-Aware Backpressure

- **Status:** Accepted
- **Context:** 500 concurrent riders and drivers need live trip updates without slow or dead mobile clients stalling shared broadcast loops or causing goroutine leaks.
- **Decision:**
  - Use **`coder/websocket`** (formerly `nhooyr.io/websocket`) for native `context.Context` cancellation and clean concurrency.
  - Keep all **state mutations on REST HTTP**; use WebSockets primarily for server→client push (plus optional driver location uplink).
  - Give each client a bounded send queue (64 messages) with priority handling: drop `Ephemeral` (`trip.driver_location`) at ≥ 50% full; evict ephemeral frames or close with `1013` if full of `Critical` (`trip.state_changed`) events.
- **Alternatives Considered:**
  - *`gorilla/websocket`:* Not chosen as primary because it lacks native `context.Context` APIs and has had maintenance gaps compared to `coder/websocket`.
  - *Unbounded send channels / synchronous broadcast writes:* Rejected. One stalled TCP socket can exhaust memory or stall all 499 other clients.
  - *Trip mutations over WebSocket:* Rejected. Harder to enforce HTTP idempotency keys, retries, status codes, and middleware.
- **Consequences:**
  - **+** Slow clients are isolated and cleanly forced to reconnect + resync via `GET /v1/trips/active`.
  - **+** Clean separation of idempotent command plane (REST) and push plane (WS).
  - **−** Clients must manage both HTTP and WS reconnects with jittered backoff.

---

## ADR-008: Fail-Closed Matching on Redis Outage (Active Trips Unaffected)

- **Status:** Accepted
- **Context:** If Redis goes down, PostgreSQL holds no driver coordinates (per ADR-003). New matches cannot determine nearest drivers safely.
- **Decision:** Return `503 Service Unavailable` + `Retry-After` for **new match requests**, WS ticket issuance, and location ingestion when Redis is unreachable. Keep **active trip transitions (`ACCEPTED`, `IN_PROGRESS`, `COMPLETED`)** fully operational via PostgreSQL.
- **Alternatives Considered:**
  - *Fallback matching against arbitrary Postgres `AVAILABLE` drivers ignoring distance:* Rejected. Sends drivers across the city, violating the core "nearest available driver" requirement.
- **Consequences:**
  - **+** Riders and drivers already on trips remain completely unaffected by a Redis outage.
  - **−** New ride requests and new WS handshakes fail closed until Redis recovers.

---

## ADR-009: `routesync:epoch` Check on Every Location Write & Geo Rebuild from Fresh Pings

- **Status:** Accepted
- **Context:** If Redis restarts without persistence, gets flushed (`FLUSHALL`), or is restored from a stale snapshot, `drivers:geo` and `driver:{id}.status = 'ON_TRIP'` hashes can be missing or silently stale. Serving old or unverified geo data risks phantom matches and ghost-candidate storms.
- **Decision:** Maintain a `routesync:epoch` UUID key in Redis and cache `expected_epoch` in Go. **Every location write Lua script and matching lookup Lua script compares `GET routesync:epoch` against `expected_epoch`.** If missing **or changed**, the service:
  1. Rejects matching briefly with `503 Retry-After: 1` (singleflight-coalesced rebuild).
  2. Deletes `drivers:geo` and `drivers:heartbeat` — **never trusting old geo data**.
  3. Re-hydrates `ON_TRIP` guards from PostgreSQL so fresh pings from busy drivers never enter `drivers:geo`.
  4. Rebuilds `drivers:geo` **exclusively from fresh incoming pings**.
  5. Writes a new `routesync:epoch` UUID and resumes matching.
- **Alternatives Considered:**
  - *Periodic reconciliation only (no epoch sentinel):* Rejected. Cannot detect a Redis snapshot restore (`changed` epoch) and leaves stale geo data active until the next tick.
  - *Relying strictly on Redis AOF/RDB persistence:* Useful operationally, but insufficient alone against accidental `FLUSHALL` or stale snapshot restores.
  - *Rebuilding `drivers:geo` from PostgreSQL coordinates:* Impossible/rejected because GPS coordinates are not persisted in PostgreSQL (ADR-003).
- **Consequences:**
  - **+** Detects both total data loss (`missing`) and stale replacement (`changed`) immediately on the next write.
  - **+** Guarantees `drivers:geo` contains only fresh, post-epoch locations.
  - **−** Brief matching pause (`503`) during rebuild until fresh pings arrive (1–3 s cadence).

---

## ADR-010: `idempotency_keys` Stored Response Table + Single Active Trip per Rider

- **Status:** Accepted
- **Context:** Network timeouts frequently cause rider clients to retry `POST /v1/trips`. Returning the *current* trip row on retry can leak later mutated state, and non-created outcomes like `409 NO_DRIVER_FOUND` also need exact replay semantics.
- **Decision:** Require `Idempotency-Key` on `POST /v1/trips` and persist the exact HTTP outcome in PostgreSQL `idempotency_keys` (`rider_id`, `idempotency_key`, `request_hash`, `trip_id`, `response_status`, `response_body`, `expires_at = NOW() + 24h`) **in the same transaction** as the trip insert (`201 MATCHED` or `409 NO_DRIVER_FOUND`). Mismatched `request_hash` for a reused key returns `422`. Also enforce **one active trip per rider** via partial unique index `uq_trips_active_rider`.
- **Alternatives Considered:**
  - *Storing idempotency keys in Redis only:* Rejected. Redis loss or eviction drops replay protection while the trip remains committed in PostgreSQL.
  - *Re-reading `trips` row without storing the response payload:* Rejected. Cannot faithfully replay the original `201` response or a `409 NO_DRIVER_FOUND` payload after subsequent state changes.
  - *Allowing multiple concurrent active trips per rider:* Rejected for v1 to keep UX, cancellation, and WS routing minimal.
- **Consequences:**
  - **+** Same key returns the exact same HTTP status and JSON body even across crashes and races.
  - **−** Requires a small hourly cleanup job for expired keys (`expires_at < NOW()`).

---

## ADR-011: Explicit Offer State Machine (`MATCHED`, 30 s Timeout), `5 km → 10 km` Expansion & Restricted Cancellation

- **Status:** Accepted
- **Context:** Drivers may decline or ignore offers, and unbounded cancellations during an active ride complicate dispatch correctness and invariants.
- **Decision:**
  - Use 7 trip states: `REQUESTED`, `MATCHED` (offer pending), `ACCEPTED`, `IN_PROGRESS`, `COMPLETED`, `CANCELLED`, `NO_DRIVER_FOUND` (**omitting `ARRIVED`** for v1 simplicity).
  - Search **5 km**, then **one expansion to 10 km** (straight-line / haversine via Redis `GEOSEARCH`); road ETA is deferred. If empty, fail fast with **`409 Conflict` (`NO_DRIVER_FOUND`)**.
  - Reserve driver in `MATCHED` with `offer_expires_at = NOW() + 30s`. Decline (`AVAILABLE`) or 30 s timeout (`OFFLINE`) transitions `MATCHED -> REQUESTED`, appends driver to `excluded_driver_ids`, and re-matches (up to 3 attempts, else `NO_DRIVER_FOUND`).
  - **Rider can cancel only in `REQUESTED` or `MATCHED`.** Once **`IN_PROGRESS`**, **only `COMPLETED` is allowed**.
  - Enforce every update transition via explicit SQL `WHERE` clauses (`status`, `version`, actor, and `offer_expires_at` guards).
- **Alternatives Considered:**
  - *Auto-accept (skip `MATCHED`):* Rejected. Leaves riders stuck on unresponsive drivers.
  - *Holding `REQUESTED` open in a background queue waiting for future drivers:* Rejected for v1; fail fast with `409 NO_DRIVER_FOUND` lets the rider retry cleanly.
  - *Three radius tiers (`3 → 6 → 10 km`) and `ARRIVED` state:* Removed to keep v1 simpler and aligned with final product decisions.
  - *Allowing mid-trip cancellation after `IN_PROGRESS`:* Rejected per final product rules.
- **Consequences:**
  - **+** Clear, minimal, SQL-enforced state machine with no ambiguous cancellation paths.
  - **−** Requires a 5-second offer-timeout reaper scanning `idx_trips_offer_expiry`.

---

## ADR-012: Request-Scoped Context Propagation & Explicit Timeouts on Every Redis/PostgreSQL Call

- **Status:** Accepted
- **Context:** Without strict timeouts and context propagation, a slow query or stalled Redis node pins goroutines and DB pool connections indefinitely, turning a brief hiccup into a full service outage.
- **Decision:** Propagate the HTTP request `context.Context` into **every** Redis and PostgreSQL call with bounded budgets: `50 ms` Redis ops, `150 ms` `pgxpool` acquire, `250 ms` PG match CTE (`statement_timeout = '300ms'`), `500 ms` PG transition tx, `500 ms` overall match deadline, `5 s` WS write deadline, and `5 s` per background worker tick (derived from root shutdown context). Never use `context.Background()` on a request path.
- **Alternatives Considered:**
  - *Default driver timeouts (often unbounded or 30–60 s):* Rejected. Allows dead/slow requests to pile up and exhaust the connection pool for minutes.
  - *Single coarse HTTP timeout (e.g., 10 s) with no per-call deadlines:* Rejected. A stalled Redis call could eat the entire budget before Postgres even runs.
- **Consequences:**
  - **+** Client disconnects and shutdown signals cancel in-flight DB/Redis work immediately.
  - **−** Requires carefully tuning budgets during Phase 5 benchmarking to avoid premature timeouts under normal Docker I/O jitter.

---

## ADR-013: Background Stale-Driver Reconciliation to PostgreSQL

- **Status:** Accepted
- **Context:** Redis detects stale heartbeats quickly, but PostgreSQL holds authoritative `availability_status`. If drivers disconnect abruptly without toggling `OFFLINE`, Redis and PostgreSQL can drift so PG still lists dead drivers as `AVAILABLE`.
- **Decision:** Run a background reconciler every **5 seconds** that evicts expired heartbeats (`> 15 s`) from Redis and executes a guarded update marking stale `AVAILABLE` drivers `OFFLINE` in PostgreSQL (`WHERE availability_status = 'AVAILABLE' AND active_trip_id IS NULL`), storing `last_seen_at` (timestamp only, no GPS coords). A 30-second backstop scan also marks any PG `AVAILABLE` driver missing from `drivers:heartbeat` as `OFFLINE`. Silent `ON_TRIP` drivers are never modified.
- **Alternatives Considered:**
  - *Redis-only stale eviction:* Rejected. Leaves PostgreSQL `availability_status = 'AVAILABLE'` permanently drifted from reality, breaking status audits and monitoring.
  - *Updating Postgres on every heartbeat:* Rejected (would re-introduce 1,000 writes/s onto PostgreSQL).
- **Consequences:**
  - **+** PostgreSQL and Redis converge automatically without adding write load on healthy pings.
  - **+** Guarded `WHERE` clause guarantees a concurrent match claim is never clobbered.
  - **−** Up to ~5–15 s lag before a dead driver shows `OFFLINE` in PostgreSQL.

---

## ADR-014: Per-Driver Token-Bucket Rate Limiting on Location Ingest

- **Status:** Accepted
- **Context:** A buggy mobile retry loop or abusive driver client sending 100+ batches/sec can starve Redis and fill the bounded ingest queue for legitimate drivers.
- **Decision:** Enforce an in-memory **token bucket keyed by authenticated `driver_id`** on `PUT /v1/drivers/location` (default: 2 requests/sec sustained, burst 5 — ample headroom for 1–3 s client batching). Excess requests return `429 Too Many Requests` + `Retry-After: 1` immediately before touching the ingest queue or Redis. Idle entries are evicted every 5 minutes (Phase 3 item).
- **Alternatives Considered:**
  - *Global rate limit only:* Rejected. One runaway client can consume the entire global quota and degrade all other drivers.
  - *Redis-backed distributed rate limiter:* Rejected for v1 single-instance simplicity (adds an extra Redis round-trip per ping). Move to edge LB / Redis sliding window in v2 if needed.
- **Consequences:**
  - **+** Isolates misbehaving drivers cheaply in memory with zero Redis overhead.
  - **−** Per-instance in v1 (acceptable since v1 is a single instance).

---

## ADR-015: Explicit Load Shedding (`503`) Under Pool Saturation & Container Resource Limits

- **Status:** Accepted
- **Context:** Under a 5,000-concurrent burst on a resource-constrained Docker Compose host, allowing every request to wait blindly for a DB connection triggers cascading timeouts and wasted work — or silent drops if queues overflow.
- **Decision:** Pin explicit CPU and memory limits on every Docker Compose container (Go, PostgreSQL, Redis). Enforce explicit **load shedding returning `503 Service Unavailable` + `Retry-After: 1`** whenever: (1) active in-flight match count passes `MAX_INFLIGHT_MATCHES`, (2) `pgxpool` acquire exceeds `150 ms`, or (3) `ingestor.queue` is full. **Accepted assignments are never silently dropped.**
- **Alternatives Considered:**
  - *Unbounded queueing / buffering:* Rejected. Causes OOM kills and latency explosions where clients have already timed out before the server even claims a driver.
  - *Silently dropping excess match requests:* Rejected. Violates correctness/contract expectations and breaks idempotency clarity.
- **Consequences:**
  - **+** Protects steady-state tail latency and keeps memory strictly bounded under extreme bursts.
  - **+** Reproducible benchmarks across machines due to pinned container limits.
  - **−** Clients receive explicit `503` during extreme saturation and must retry (safely via `Idempotency-Key`).

---

## ADR-016: Deterministic Graceful Shutdown Sequence

- **Status:** Accepted
- **Context:** Stopping the container abruptly drops in-flight match transactions mid-flight, drops pending location batches, and leaves WebSocket clients hanging until read deadlines expire.
- **Decision:** On `SIGINT`/`SIGTERM`, run a 7-step ordered shutdown within a 15 s deadline (`stop_grace_period: 20s`): (1) flip `/readyz` to `503`; (2) `httpServer.Shutdown` to stop new requests and **drain in-flight matches**; (3) cancel background reapers cleanly; (4) drain & flush `ingestor.queue` (≤ 2 s); (5) final outbox poll (≤ 1 s); (6) send WebSocket close frame **`1001 Going Away`** to all clients (≤ 2 s); (7) close PG/Redis pools and flush logs.
- **Alternatives Considered:**
  - *Immediate exit on signal:* Rejected. Causes avoidable connection resets, stalled client reconnects, and dropped unflushed events.
- **Consequences:**
  - **+** Zero dropped in-flight matches during clean deploys/restarts; fast client reconnects via `1001`.
  - **−** Restarts take slightly longer (typically < 1–3 s when healthy, capped at 15 s).

---

## ADR-017: Short-Lived HMAC Tokens (15 min) + Single-Use WebSocket Tickets

- **Status:** Accepted
- **Context:** WebSocket handshakes cannot easily send custom `Authorization` headers from browser clients, and placing raw user IDs or long-lived tokens in query strings exposes them to impersonation and access logs. Meanwhile, full OAuth/JWT infrastructure (JWKS rotation, identity service) is heavier than v1 requires.
- **Decision:** Authenticate REST calls with **short-lived HMAC-SHA256 tokens per role (15 min expiry)** behind a Go **`TokenVerifier` interface** (allowing drop-in replacement with JWT later). Issue **single-use 30 s WebSocket tickets** via `POST /v1/ws/ticket`, stored in Redis (`ws:ticket:{ticket}`) and atomically consumed once via **`GETDEL`** during `GET /v1/ws?ticket=...`.
- **Alternatives Considered:**
  - *Raw `user_id` query param on WebSocket:* Rejected. Zero authentication; allows trivial impersonation.
  - *Long-lived bearer token / JWT in WebSocket query string:* Rejected. Leaks credentials into reverse proxy and access logs.
  - *Full OAuth2 / external IdP in v1:* Rejected as unnecessary scope/infrastructure for v1.
- **Consequences:**
  - **+** Prevents WS impersonation and ticket replay with one atomic Redis command (`GETDEL`).
  - **+** Zero handler changes required when upgrading from HMAC tokens to asymmetric JWTs.
  - **−** WS reconnect requires one quick REST call (`POST /v1/ws/ticket`) before opening the socket.

---

## ADR-018: Structured JSON Logging (`log/slog`) & Prometheus Metrics

- **Status:** Accepted
- **Context:** Diagnosing match latency spikes, contention failures, offer timeouts, or silent Redis rebuilds without structured correlation logs and histograms turns load testing into guesswork.
- **Decision:** Use Go standard library **`log/slog`** (JSON to `stdout`) with mandatory correlation fields (`request_id`, `trip_id`, `driver_id`, `rider_id`, `epoch`), excluding tokens/secrets/raw GPS streams from `INFO` logs. Expose Prometheus metrics at `/metrics` covering **match latency** (overall + Redis/PG stage histograms), **claim failures** (by reason), **pending offers** gauge, offer outcomes, **WebSocket connection count**, dropped frames, location ingest/rate limits, stale reconciliations, epoch rebuilds, idempotency replays, `pgxpool` stats, and Go runtime stats.
- **Alternatives Considered:**
  - *Plain-text `fmt.Printf` / stdlib `log`:* Rejected. Hard to parse, filter, and correlate concurrent requests under load.
  - *Heavy OpenTelemetry distributed tracing stack in v1:* Deferred. Adds collector/backend containers unnecessary for a single-instance Docker Compose service; `request_id` + histograms give full v1 visibility.
- **Consequences:**
  - **+** Zero extra logging dependencies; directly answers p95 SLA and contention questions in Phase 5.
  - **−** Minor metric cardinality discipline required (never use `trip_id`, `driver_id`, or `rider_id` as Prometheus labels).


---

## ADR-019: `AUTH_HMAC_SECRET` Enforcement & Stdlib HMAC-SHA256 Token Format

- **Status:** Accepted (Phase 2 Addendum)
- **Context:** Phase 2 needs role-based access control on driver endpoints without introducing a full JWT library or external identity provider.
- **Decision:** Require `AUTH_HMAC_SECRET` (≥ 32 bytes) in the environment, failing startup if missing or too short. Implement `internal/auth` using Go stdlib (`crypto/hmac`, `crypto/sha256`, `encoding/base64`, `encoding/json`) producing `base64url(payload).base64url(signature)` tokens with `role`, `sub`, `iat`, and `exp` (15 min expiry) behind a `TokenVerifier` interface.
- **Alternatives Considered:**
  - *Generating a random secret on startup if missing:* Rejected. Silently invalidates tokens on restart and hides misconfiguration.
  - *Adding a third-party JWT library in Phase 2:* Rejected for minimal dependencies; the `TokenVerifier` interface allows swapping in asymmetric JWTs later with zero handler changes.
- **Consequences:**
  - **+** Zero new dependencies; constant-time signature verification via `hmac.Equal`.
  - **−** Symmetric secret must be shared across instances in v2 (or replaced by JWT).

---

## ADR-020: Updated `STALE_DRIVER_TTL` (30 s) & Reconciliation Interval (10 s)

- **Status:** Accepted (Phase 2 Addendum; supersedes `15s` / `5s` defaults in ADR-005 & ADR-013)
- **Context:** Mobile networks experience short signal drops exceeding 10 s. Aggressive 15 s eviction can cause unnecessary `AVAILABLE -> OFFLINE` flapping and extra PostgreSQL updates.
- **Decision:** Default `STALE_DRIVER_TTL` to **`30s`** and `RECONCILE_INTERVAL` to **`10s`**.
- **Alternatives Considered:**
  - *Keeping `15s` / `5s`:* Rejected as unnecessarily aggressive for real-world cellular jitter on 1–3 s client batches.
- **Consequences:**
  - **+** Fewer false-positive offline transitions and lower reconciliation write load on PostgreSQL.
  - **−** A silently dead driver can remain `AVAILABLE` for up to 30–40 s before reconciliation.

---

## ADR-021: Location Rate Limit Default (2 req/s, Burst 5) with Standard Error Envelope

- **Status:** Accepted (Phase 2 Addendum; updates burst from 4 to 5 in ADR-014)
- **Context:** Clients batch location updates every 1–3 s and may burst slightly when flushing queued pings after a brief disconnect.
- **Decision:** Implement an in-memory per-driver token bucket using Go stdlib (`sync` + `time`) with defaults **`2 req/s`** and **burst `5`**. Exceeding the limit returns `429 Too Many Requests` with `Retry-After: 1` and the standard error body.
- **Alternatives Considered:**
  - *Adding `golang.org/x/time/rate`:* Rejected to avoid adding a dependency for a ~50-line token bucket.
- **Consequences:**
  - **+** Zero external dependencies; absorbs reconnect bursts while stopping runaway clients.
  - **−** Per-instance in v1; revisit edge/Redis rate limiting in v2.

---

## ADR-022: Standard JSON Error Body & `X-Request-ID` Middleware

- **Status:** Accepted (Phase 2 Addendum)
- **Context:** Consistent client error handling and log correlation require a uniform error payload and per-request identifier across all endpoints.
- **Decision:** Return all API errors as `{"error":{"code":"<CODE>","message":"<text>","request_id":"<id>"}}`. Add Gin middleware that **always generates a fresh UUIDv4 server-side** for `X-Request-ID`, ignores any client-supplied `X-Request-ID` header (never echoing untrusted input), sets `X-Request-ID` on every response, and stores it in request context for error responses and structured logs.
- **Alternatives Considered:**
  - *Ad-hoc `gin.H{"error": "..."}` strings:* Rejected. Harder for clients to branch on error codes reliably and lacks request correlation.
- **Consequences:**
  - **+** Predictable error contract for clients and fast debugging via `request_id`.
  - **−** Slightly more boilerplate helper calls in handlers (centralized in `internal/httpapi/errors.go`).

---

## ADR-023: Dedicated Metrics HTTP Listener (`METRICS_PORT`, Default 9090)

- **Status:** Accepted (Phase 2 Addendum)
- **Context:** Exposing `/metrics` on the main API port risks accidentally exposing internal operational metrics publicly and mixes scraper traffic with client API middleware.
- **Decision:** Configure `METRICS_PORT` (default `9090`) and start a separate minimal `http.Server` serving `/metrics`, shut down cleanly alongside the API server. Actual Prometheus metrics are registered in a later phase.
- **Alternatives Considered:**
  - *Mounting `/metrics` on the main Gin router (`HTTP_PORT`):* Rejected to preserve clean separation between public API and internal telemetry ports.
- **Consequences:**
  - **+** Operational isolation with minimal code; easy firewalling in deployment.
  - **−** One additional listener port to manage and gracefully shut down.

---

## ADR-024: Database Migrations via `golang-migrate/migrate/v4` (`cmd/migrate`)

- **Status:** Accepted (Phase 2)
- **Context:** The design docs leave the migration tool unspecified. Migrations must be versioned, append-only SQL files, idempotent on rerun, and runnable on Windows/macOS/Linux without requiring developers to install an external CLI binary.
- **Decision:** Use **`github.com/golang-migrate/migrate/v4`** with the **`database/pgx/v5`** and **`source/file`** drivers inside a small Go runner `cmd/migrate/main.go`, invoked via `make migrate` (`go run ./cmd/migrate`).
- **Alternatives Considered:**
  - *`goose`:* Capable alternative, but `golang-migrate` is the most widely adopted Go migration tool with explicit `*.up.sql` / `*.down.sql` pairs and native `pgx/v5` support.
  - *External `migrate` CLI binary only:* Rejected because it adds a manual host installation step (especially on Windows).
  - *Running migrations automatically inside `cmd/routesync/main.go` on every boot:* Rejected for v1 in favor of explicit `make migrate`, avoiding accidental concurrent schema races when scaling to multiple instances in v2.
- **Consequences:**
  - **+** Reproducible, cross-platform `make migrate` using only Go; idempotent (`ErrNoChange` treated as success).
  - **−** Adds `github.com/golang-migrate/migrate/v4` to `go.mod`.

---

## ADR-025: Driver Resource Access Policy & `admin` Role

- **Status:** Accepted
- **Context:** Phase 2 introduces `POST /v1/drivers`, `GET /v1/drivers/:id`, and `PUT /v1/drivers/:id/availability`, which require explicit role boundaries beyond rider/driver.
- **Decision:** Define three roles (`rider`, `driver`, `admin`):
  - **`admin`:** Can create drivers and read or change any driver's availability.
  - **`driver`:** Can read and change availability for **their own ID only** (`claims.Subject == :id`); accessing another driver's ID returns `403 FORBIDDEN`.
  - **`rider`:** Cannot access any driver endpoint (`403 FORBIDDEN`).
- **Alternatives Considered:**
  - *Allowing any driver to create or read any other driver:* Rejected. Breaks least privilege and leaks driver records across accounts.
  - *Driver self-service-only status route:* Replaced with `PUT /v1/drivers/:id/availability` so admins can manage any driver using the same endpoint.
- **Consequences:**
  - **+** Clear least-privilege authorization boundary aligned with the HMAC/JWT `TokenVerifier` model.
  - **−** Automated setup scripts and tests need an `admin`-role token to seed drivers via HTTP.

---

## ADR-026: Strict Uppercase Driver Availability Status Values

- **Status:** Accepted
- **Context:** Silently normalizing lowercase or padded values (e.g., `" available "`) hides client contract bugs and diverges from the database `CHECK` constraint (`'OFFLINE'`, `'AVAILABLE'`, `'ON_TRIP'`).
- **Decision:** Require **exact uppercase** `"AVAILABLE"` or `"OFFLINE"` in `PUT /v1/drivers/:id/availability`. Any other value (including lowercase, mixed case, or whitespace-padded strings) is rejected with `400 INVALID_STATUS` using the standard error body.
- **Alternatives Considered:**
  - *`strings.ToUpper(strings.TrimSpace(...))` normalization:* Rejected. Masks malformed client payloads and creates inconsistency across API layers.
- **Consequences:**
  - **+** Exact match between API validation and PostgreSQL `CHECK` constraint vocabulary.
  - **−** Clients sending lowercase strings immediately receive `400 INVALID_STATUS`.

---

## ADR-027: Availability Toggle Redis Failure Policy (Commit PG First, Return `503`)

- **Status:** Accepted (Phase 3)
- **Context:** `PUT /v1/drivers/:id/availability` must update PostgreSQL (authoritative status) and keep Redis (`drivers:geo`, `drivers:seen`, `drivers:on_trip`) in sync, without 2PC.
- **Decision:** Commit the PostgreSQL transition **first**, then sync Redis (`OFFLINE`: `ZREM drivers:geo`, `ZREM drivers:seen`, `SREM drivers:on_trip`; `AVAILABLE`: `SREM drivers:on_trip`, `ZADD drivers:seen <server_now_ms> <id>`). If Redis fails, return **`503 Service Unavailable`** with the standard error body (`REDIS_UNAVAILABLE`), leaving the PostgreSQL update committed. The background reconciler repairs any drift, and client retries are safe and idempotent.
- **Alternatives Considered:**
  - *Silently returning `200 OK` on Redis failure:* Rejected. Hides degraded infrastructure from clients and leaves `OFFLINE` drivers temporarily visible in Redis without signaling the caller to retry.
  - *Rolling back PostgreSQL when Redis fails:* Rejected. Requires wrapping Redis inside a DB transaction (holding locks across network I/O) and still cannot guarantee atomicity if the commit itself fails after Redis mutates.
- **Consequences:**
  - **+** PostgreSQL remains authoritative with no distributed transaction or lock held over Redis I/O.
  - **+** Callers receive explicit `503` feedback and can retry safely.
  - **−** Temporary Redis/PG drift is possible during a Redis outage until retry or reconciliation completes.

---

## ADR-028: Cold-Start `routesync:epoch` Initialization & `ON_TRIP` Guard Set Hydration

- **Status:** Accepted (Phase 3)
- **Context:** If Redis starts empty (cold start) or loses data (`FLUSHALL`, restart without persistence), `routesync:epoch` is missing and `ON_TRIP` drivers could be mistakenly re-added to `drivers:geo` by incoming location pings.
- **Decision:** Use the fixed key `routesync:epoch`. On startup (before `/readyz` returns `200`), set `routesync:epoch` to a new UUIDv4 if missing (`SET ... NX`), read the active epoch as `expectedEpoch`, and load all `ON_TRIP` drivers from PostgreSQL (`SELECT id FROM drivers WHERE availability_status = 'ON_TRIP'`) into the Redis set `drivers:on_trip`. On runtime epoch mismatch returned by the location Lua script, perform a singleflight rebuild (`DEL` spatial/heartbeat/last-ts/guard keys, re-hydrate `ON_TRIP` from PostgreSQL, `SET routesync:epoch <new-uuid>`), and retry the location write once.
- **Alternatives Considered:**
  - *Deferring epoch creation until the first location write:* Rejected. Leaves readiness green while Redis lacks `ON_TRIP` guards, risking `ON_TRIP` leaks into `drivers:geo`.
  - *Making the epoch key configurable (`ROUTESYNC_EPOCH_KEY`):* Rejected as unnecessary configuration surface for a single internal sentinel key.
- **Consequences:**
  - **+** `/readyz` only reports `200` after Redis epoch and `ON_TRIP` guards are initialized.
  - **+** Runtime `DEL routesync:epoch` triggers safe rebuild with `ON_TRIP` preservation.
  - **−** Startup depends on both PostgreSQL and Redis being reachable to hydrate the guard set.

---

## ADR-029: Synchronous `PUT /v1/drivers/location` `202` Body & Deferred Micro-Batcher

- **Status:** Accepted (Phase 3; supersedes async micro-batcher timing in `ADR-004` for v1 Phase 3)
- **Context:** `ADR-004` specified an asynchronous bounded micro-batcher with coalescing per driver, returning `202` immediately before Redis writes complete. However, the Phase 3 endpoint contract requires synchronous `{"accepted": n, "dropped_out_of_order": m}` counts based on Redis's per-driver last-accepted timestamp.
- **Decision:** Validate the entire JSON array batch `[{"lat","lng","ts"}]` synchronously (`max 50` via `LOCATION_MAX_BATCH`; invalid point → `400 VALIDATION_ERROR`; > max → `400 BATCH_TOO_LARGE`). Execute **one Redis Lua script call per HTTP request** checking `routesync:epoch`, `drivers:on_trip`, and per-driver `drivers:last_ts` (fixed-width UTC RFC 3339 nanosecond string), counting `accepted` and `dropped_out_of_order`, updating `ZADD drivers:seen` (server time) and `GEOADD drivers:geo` (skipped for `ON_TRIP`), and returning `202 Accepted` with `{"accepted": n, "dropped_out_of_order": m}`. Defer the async micro-batcher until Phase 6 load testing (`T1`) demonstrates it is needed.
- **Alternatives Considered:**
  - *Fire-and-forget async micro-batcher:* Rejected. Cannot know `dropped_out_of_order` against Redis's stored `last_ts` before replying.
  - *Bounded micro-batcher with synchronous reply channels:* Rejected for Phase 3 simplicity; adds ~15 ms latency and coordination complexity without demonstrated need yet.
- **Consequences:**
  - **+** Exact, deterministic `accepted` and `dropped_out_of_order` counts in every `202` response.
  - **+** Zero buffered pings lost on abrupt shutdown/crash.
  - **−** One Redis Lua round-trip per HTTP batch (still cheap since clients batch points every 1–3 s).

---

## ADR-030: `drivers:available` Guard Set for `drivers:geo` Admission

- **Status:** Accepted (Phase 3 Fix)
- **Context:** Guarding `drivers:geo` solely with `drivers:on_trip` prevents busy drivers from entering the spatial index, but still allows `OFFLINE` drivers who continue sending location pings to pollute `drivers:geo` with ghost candidates that PostgreSQL later has to reject during matching.
- **Decision:** Maintain a Redis Set `drivers:available`. After PostgreSQL commits `PUT /v1/drivers/:id/availability`, `SADD drivers:available <id>` when `AVAILABLE` and `SREM drivers:available <id>` when `OFFLINE` (using the existing `503` Redis failure policy from `ADR-027`). The location Lua script calls `GEOADD drivers:geo` **only if** the driver is a member of `drivers:available` **and** not a member of `drivers:on_trip`. Otherwise, in-order points are still counted as `accepted` and still update `drivers:seen` and `drivers:last_ts`.
- **Alternatives Considered:**
  - *Checking PostgreSQL on every location ping:* Rejected. Reintroduces high-frequency reads on PostgreSQL from hot location ingestion.
  - *Relying only on `drivers:on_trip` and letting matching filter `OFFLINE` rows:* Rejected. Correctness holds, but ghost `OFFLINE` candidates waste `GEOSEARCH COUNT 25` slots and cause avoidable failed claim queries.
- **Consequences:**
  - **+** Keeps `drivers:geo` clean of `OFFLINE` drivers with zero PostgreSQL reads on location ingestion.
  - **+** `OFFLINE` drivers still have `drivers:seen` and `drivers:last_ts` updated without failing their upload.
  - **−** One extra `SISMEMBER` inside the location Lua script and one extra `SADD`/`SREM` in the availability sync pipeline (negligible overhead).

---

## ADR-031: Phase 4 Offer State Machine (Conditional `WHERE`, No Request `version` in v1)

- **Status:** Accepted (Phase 4)
- **Context:** Drivers may accept, decline, or ignore offers, and riders may cancel before pickup. Concurrent actions (e.g., late accept racing the offer timeout reaper) must produce exactly one winner without read-then-write bugs.
- **Decision:** Enforce every transition (`accept`, `decline`, `start`, `complete`, `cancel`, and reaper timeout) via a single conditional SQL `UPDATE` whose `WHERE` clause checks allowed `status`, actor (`driver_id`/`rider_id`), and `offer_expires_at` (`> NOW()` for accept, `<= NOW()` for timeout). Transition request bodies omit `version` in v1; the database still increments `trips.version` and appends a `trip_events` row in the same transaction. On decline/cancel/complete, the driver returns to `AVAILABLE` in PG (`SREM drivers:on_trip`, `SADD drivers:available`) and re-enters `drivers:geo` on their next ping. On timeout, the driver becomes `OFFLINE` in PG and is removed from `drivers:on_trip`, `drivers:available`, `drivers:geo`, and `drivers:seen`.
- **Alternatives Considered:**
  - *Requiring clients to send `version` in v1 transition requests:* Deferred to keep the v1 API minimal; SQL `status`, actor, and `offer_expires_at` guards prevent invalid transitions and race double-wins.
  - *Checking `offer_expires_at` in Go before issuing `UPDATE`:* Rejected as vulnerable to TOCTOU races.
- **Consequences:**
  - **+** Deterministic single-winner semantics for accept vs. timeout and cancel vs. accept.
  - **−** Returning drivers are absent from `drivers:geo` until their next location ping arrives (documented for driver apps).

---

## ADR-032: Single-Statement CTE Claim Transaction (Initial Match & Re-Match)

- **Status:** Accepted (Phase 4; implements `ADR-002`)
- **Context:** High contention on nearby drivers causes lock queuing if requests lock one candidate at a time or use plain `FOR UPDATE`.
- **Decision:** Pass up to `MATCH_CANDIDATE_COUNT` (25) ordered `(driver_id, distance_m)` pairs from Redis `GEOSEARCH` into a single-statement PostgreSQL CTE using `unnest($1::uuid[], $2::int[]) WITH ORDINALITY`, filtering `d.availability_status = 'AVAILABLE' AND NOT (d.id = ANY($excluded_driver_ids))`, with `ORDER BY rc.ord LIMIT 1 FOR UPDATE OF d SKIP LOCKED`. The same statement creates/updates `trips` (`MATCHED`, `offer_expires_at = NOW() + OFFER_TTL`), updates `drivers` (`ON_TRIP`, `active_trip_id`), appends `trip_events`, and (for initial match) writes `idempotency_keys` atomically.
- **Alternatives Considered:**
  - *Looping one transaction per candidate:* Rejected; multiplies round-trips and fails to leverage `SKIP LOCKED` ordering in one shot.
- **Consequences:**
  - **+** Zero head-of-line lock blocking and zero multi-row deadlocks.
  - **+** Atomic consistency across `trips`, `drivers`, `trip_events`, and `idempotency_keys`.

---

## ADR-033: Stored-Response Idempotency Replay & Hourly Cleanup

- **Status:** Accepted (Phase 4; implements `ADR-010`)
- **Context:** Retries of `POST /v1/trips` must return the exact outcome of the first request (`201 MATCHED` or `409 NO_DRIVER_FOUND`) without leaking subsequent mutations or creating duplicate trips.
- **Decision:** Require `Idempotency-Key` (non-empty, ≤ 128 bytes) on `POST /v1/trips`. Compute SHA-256 of canonical `(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)`. Fast-path lookup returns stored `(response_status, response_body)` with `Idempotency-Replayed: true` if hashes match, or `422 IDEMPOTENCY_KEY_REUSED` if hashes differ. Insert into `idempotency_keys` (TTL `IDEMPOTENCY_TTL=24h`) in the same transaction as the trip outcome (`201` or `409`). Concurrent duplicate races hitting `23505` on `idempotency_keys` PK or `uq_trips_rider_idempotency` re-read and replay the winning row. An hourly goroutine deletes expired rows in bounded batches.
- **Alternatives Considered:**
  - *Redis-only idempotency storage:* Rejected; Redis loss would drop replay safety for committed Postgres trips.
- **Consequences:**
  - **+** Exact replay across crashes, retries, and concurrent duplicates.
  - **−** Adds one PK lookup before matching and one hourly cleanup batch query.

---

## ADR-034: Non-Blocking Semaphore Load Shedding on `POST /v1/trips`

- **Status:** Accepted (Phase 4; implements `ADR-015`)
- **Context:** Bursts of concurrent `POST /v1/trips` requests can saturate Go goroutines, Redis, and PostgreSQL connections before requests finish.
- **Decision:** Guard `POST /v1/trips` with a buffered-channel semaphore sized to `MAX_INFLIGHT_MATCHES` (default `200`). Non-blocking acquire immediately rejects overflow with `503 Service Unavailable` (`LOAD_SHEDDED`), `Retry-After: 1`, and the standard error body. Released via `defer` after the request finishes so accepted assignments always complete deterministically.
- **Alternatives Considered:**
  - *Unbounded queueing:* Rejected; hides overload and causes cascading timeouts.
- **Consequences:**
  - **+** Hard cap on concurrent match execution; zero silent drops of accepted assignments.
  - **−** Callers must retry `503` responses safely using the same `Idempotency-Key`.

---

## ADR-035: Single-Use WebSocket Tickets (`GETDEL ws:ticket:<ticket>`)

- **Status:** Accepted (Phase 5; refines `ADR-017`)
- **Context:** Browser/mobile WebSocket handshakes cannot easily attach custom `Authorization` headers, and putting bearer tokens in query strings exposes them to logs.
- **Decision:** Issue CSPRNG tickets via `POST /v1/ws/ticket` (`rider` or `driver` only; `admin` gets `403 FORBIDDEN`), stored in Redis at `ws:ticket:<ticket>` as `{"role":"rider|driver","user_id":"<uuid>"}` with TTL `WS_TICKET_TTL=30s`. `GET /v1/ws?ticket=<t>` consumes the ticket atomically via `GETDEL`. Missing, expired, or reused tickets return `401 UNAUTHORIZED` before upgrade. Tickets are never logged.
- **Alternatives Considered:**
  - *Passing the 15-minute HMAC token in query params:* Rejected; exposes long-lived credentials in URLs/logs.
- **Consequences:**
  - **+** Single atomic command prevents replay and impersonation.
  - **−** Reconnects require one REST call to mint a new ticket.

---

## ADR-036: Hub Backpressure Policy (Close Slow Client with `1013`)

- **Status:** Accepted (Phase 5; simplifies `ADR-007` for Phase 5)
- **Context:** Without bounded send queues, one slow TCP reader can exhaust memory or stall the outbox dispatcher for all other users.
- **Decision:** Give every WebSocket connection a buffered outbound channel of `WS_SEND_BUFFER=64` drained by a single writer goroutine. Enqueues are non-blocking; if a client's buffer is full, immediately close that connection with close code `1013` (*Try Again Later*) so the dispatcher never blocks. The client reconnects with a fresh ticket and resyncs via REST.
- **Alternatives Considered:**
  - *Blocking sends inside the dispatcher:* Rejected; lets a single slow socket stall delivery for all users.
  - *Priority ephemeral drop-at-32 policy:* Deferred because live `trip.driver_location` push is not in Phase 5.
- **Consequences:**
  - **+** Bounded per-client memory and non-blocking fan-out.
  - **−** Slow clients must reconnect and resync state via REST.

---

## ADR-037: At-Least-Once Outbox Dispatcher with Option C Marking

- **Status:** Accepted (Phase 5; refines `ADR-006`)
- **Context:** Requiring `dispatched_at` to stay `NULL` whenever any recipient is offline causes permanently offline rows (e.g., closed apps or `NO_DRIVER_FOUND` events) to head-of-line block the `LIMIT 100` outbox batch indefinitely.
- **Decision:** Poll `trip_events WHERE dispatched_at IS NULL ORDER BY created_at ASC, id ASC LIMIT OUTBOX_BATCH` (`100`) every `OUTBOX_POLL_INTERVAL=200ms` (a post-commit nudge channel may be added later as an optimization). Push non-blockingly to every live recipient's hub connection, then run conditional `UPDATE trip_events SET dispatched_at = NOW() WHERE id = $1 AND dispatched_at IS NULL` when all live recipients were enqueued or when no recipient is live (Option C). If enqueue fails for a live recipient, close that connection with `1013` so it resyncs on reconnect.
- **Alternatives Considered:**
  - *Leaving offline events undispatched forever:* Rejected due to head-of-line blocking and incompatibility with Invariant 5 (`undispatched = 0`).
- **Consequences:**
  - **+** Outbox drains deterministically without stalling on offline users.
  - **+** Connected clients receive at-least-once delivery and dedupe on `(trip_id, trip_version)`.

---

## ADR-038: Offline Resync via REST (No WebSocket Replay in v1)

- **Status:** Accepted (Phase 5)
- **Context:** Replaying missed event streams over WebSocket adds server-side cursor tracking and buffering complexity when clients already have authoritative REST read endpoints.
- **Decision:** Do not replay missed WebSocket events on reconnect in v1. After reconnecting with a fresh ticket, clients call `GET /v1/trips/active` or `GET /v1/trips/:id` to obtain authoritative state from PostgreSQL.
- **Alternatives Considered:**
  - *Last-Event-ID replay buffer in Redis/Go:* Rejected for v1 simplicity.
- **Consequences:**
  - **+** Stateless reconnect semantics anchored to PostgreSQL truth.
  - **−** Reconnecting clients make one REST call to resync.

---

## ADR-039: Prometheus Metrics via `client_golang` on Dedicated `/metrics` Port

- **Status:** Accepted (Phase 6; refines `ADR-018` & `ADR-023`)
- **Context:** Phase 6 needs quantitative latency, error, contention, WebSocket, outbox, and pool-saturation visibility without risking high-cardinality explosions or exposing `pprof` on the metrics port.
- **Decision:** Use `github.com/prometheus/client_golang` with a dedicated registry served on `METRICS_PORT` (`9090`) at `/metrics` only (no `pprof`). Register the unified `routesync_` metric set (see `open-questions.md` `P6-1`), using `result` as the single label on `routesync_match_duration_seconds`, dropping `routesync_ws_dropped_ephemeral_total`, and including the Go runtime and process collectors (`go_goroutines` powers the T7 leak check). Never use `driver_id`, `trip_id`, or `rider_id` as labels.
- **Alternatives Considered:**
  - *OpenTelemetry collector stack:* Rejected for v1 operational simplicity.
  - *Adding duplicate aliases or `pprof` handlers:* Rejected to keep scraping clean and obey the `/metrics`-only rule.
- **Consequences:**
  - **+** Bounded label cardinality, zero debug endpoints exposed, and direct visibility into Phase 6 gates.
  - **−** Callers must check `go_goroutines` before process shutdown rather than attaching `pprof`.

---

## ADR-040: `pgxpool` Acquire Timeout (`POOL_ACQUIRE_TIMEOUT=150ms`)

- **Status:** Accepted (Phase 6; resolves deferred `P2-8`/`P3-8`/`P4-8`)
- **Context:** `pgxpool.Config` has no built-in `AcquireTimeout` field. Under heavy bursts or a paused database, waiting the full `DB_QUERY_TIMEOUT` (`500ms`) for a connection hides pool saturation from query slowness and delays fail-fast load shedding.
- **Decision:** Enforce `POOL_ACQUIRE_TIMEOUT=150ms` by wrapping `pool.Acquire(acqCtx)` with `context.WithTimeout(ctx, poolAcquireTimeout)` in a shared helper (`internal/platform/postgres`). Classify an error as a pool acquire timeout **only** when `pool.Acquire` itself returns `context.DeadlineExceeded`; map it to HTTP `503` (`POOL_TIMEOUT`, `Retry-After: 1`) and increment `routesync_db_pool_acquire_timeouts_total`. Query execution timeouts retain their existing behavior and do not increment that counter.
- **Alternatives Considered:**
  - *Relying on PostgreSQL `statement_timeout`:* Rejected; does not bound client-side wait time inside `pgxpool`.
  - *Single timeout covering acquire + query:* Rejected; conflates connection wait with SQL execution time.
- **Consequences:**
  - **+** Clean, testable distinction between pool starvation and slow queries.
  - **−** Slight boilerplate to acquire/release connections through the shared helper.

---

## ADR-041: Cross-Platform Go Load & Chaos Harness (`cmd/loadtest` & `scripts/chaos`)

- **Status:** Accepted (Phase 6)
- **Context:** Verification needs to run reproducibly on both Windows and Linux without requiring developers to install third-party load generators (`k6`, `wrk`, `vegeta`) or bash-only scripts.
- **Decision:** Implement `cmd/loadtest` in pure Go (supporting profiles `t1`–`t4` and `t7`) using HMAC token minting, HTTP keep-alive pools, `coder/websocket`, exact HDR-free percentile calculation, and JSON result output. Implement `scripts/chaos` as a Go CLI driving `docker compose stop`/`start`/`pause`/`unpause` and Redis `DEL routesync:epoch` for `T5` and `T6`, with zero hardcoded host paths.
- **Alternatives Considered:**
  - *Shell scripts (`curl` / `bash`) or `k6`:* Rejected due to poor Windows PowerShell parity and extra runtime dependencies.
- **Consequences:**
  - **+** Single toolchain (`go run`) works identically on Windows and Linux and speaks RouteSync's exact auth/WS protocol.
  - **−** Minor maintenance of custom load-driver code inside the repo.

---

## ADR-042: Containerized Service & Shared-Host Benchmark Rig

- **Status:** Accepted (Phase 6)
- **Context:** Reproducible benchmarks require a multi-stage container image with pinned resource limits and explicit documentation of the execution environment.
- **Decision:** Build RouteSync with a multi-stage `Dockerfile` (Go builder → Alpine runtime, non-root user, no secrets baked in). Run `routesync` in `deploy/docker-compose.yml` with `2.0` CPUs and `512M` RAM (`stop_grace_period: 20s`, `depends_on` healthy `postgres` and `redis`), keeping `postgres` (`1.0` CPU, `512M`) and `redis` (`0.5` CPU, `256M`) unchanged. Run `cmd/loadtest` on the host, record CPU, RAM, OS, Docker version, and Go version in `docs/benchmarks/results.md`, and explicitly note that a shared host affects absolute latency.
- **Alternatives Considered:**
  - *Running RouteSync directly on the host during benchmarks:* Rejected; lacks enforced CPU/RAM limits and doesn't exercise the container image or `SIGTERM` behavior.
- **Consequences:**
  - **+** Tests the exact production-shaped container with pinned cgroup limits.
  - **−** Host-side load generator shares CPU/memory with Docker Desktop / VM, impacting absolute tail latency.
