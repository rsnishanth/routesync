# RouteSync

A real-time ride-matching service in Go. Redis serves the live geo index and suggests candidate drivers. PostgreSQL makes the assignment decision inside a single transaction, so a driver can never hold two active trips. Trip events reach riders and drivers over WebSocket through a transactional outbox.

## Architecture

- **Location ingest:** `PUT /v1/drivers/location` takes batches of up to 50 points. A Lua script checks the Redis epoch, drops out-of-order timestamps per driver, skips drivers who are not available or are on a trip, and updates `drivers:geo` and `drivers:seen`.
- **Matching:** `POST /v1/trips` runs `GEOSEARCH` at 5 km, then 10 km, and claims one candidate in a single SQL statement with `FOR UPDATE SKIP LOCKED`.
- **Double-booking guard:** partial unique indexes `uq_trips_active_driver` and `uq_trips_active_rider`, plus conditional `UPDATE ... WHERE` for every state change.
- **Offers:** a driver has 30 s to accept. A decline or timeout moves the trip to the next candidate. A reaper goroutine enforces expiry in SQL.
- **Events:** each trip change writes a `trip_events` row in the same transaction. A dispatcher pushes unsent events to WebSocket clients and marks them dispatched (at-least-once).
- **Failure handling:** if Redis is down, the epoch changes, or the Postgres pool is saturated, the service returns 503 with a standard error body. Nothing is assigned silently.
- **Epoch rebuild:** when `routesync:epoch` is missing or changed, the geo index is rebuilt from fresh pings, and ON_TRIP drivers are reloaded from Postgres.

## Stack

Go 1.27, Gin, pgx/v5, go-redis, coder/websocket, golang-migrate, Prometheus client_golang, Docker Compose.

## Quick start

Requires Go, Docker Desktop, and Make (or `scripts/dev.ps1` on Windows).

make up # PostgreSQL 16 and Redis 7 via Docker Compose
make migrate # apply schema
make run # start the service on :8080, metrics on :9090
make test # unit tests
make lint # go vet and gofmt check

Required environment: `POSTGRES_DSN`, `REDIS_ADDR`, `AUTH_HMAC_SECRET` (at least 32 bytes). See `.env.example`. If ports 5432 or 6379 are in use, set `POSTGRES_PORT` and `REDIS_PORT`.

## API

| Method | Path | Role |
|---|---|---|
| GET | `/healthz`, `/readyz` | public |
| POST | `/v1/drivers` | admin |
| GET | `/v1/drivers/:id` | admin, or the driver |
| PUT | `/v1/drivers/:id/availability` | admin, or the driver |
| PUT | `/v1/drivers/location` | driver |
| POST | `/v1/riders` | admin |
| GET | `/v1/riders/:id` | admin, or the rider |
| POST | `/v1/trips` | rider (requires `Idempotency-Key`) |
| GET | `/v1/trips/active`, `/v1/trips/:id` | rider or driver party to the trip, or admin |
| POST | `/v1/trips/:id/{accept,decline,start,complete}` | driver |
| POST | `/v1/trips/:id/cancel` | rider |
| POST | `/v1/ws/ticket` | rider or driver |
| GET | `/v1/ws?ticket=…` | single-use ticket |

## Benchmarks

Run on a single development machine: Docker Desktop VM with 6 GB RAM, Docker Compose resource limits on RouteSync (2.0 CPU, 512 MB) and PostgreSQL and Redis, load generator on the host. Absolute latencies include the load generator sharing the machine.

| Target | Load | Gate | Result | Double-booking rows |
|---|---|---|---|---|
| T1 Location ingest | 1,000 updates/s, 60 s | 0 × 5xx | TBD | TBD |
| T2 Steady state | 150 match/s + 1,000 updates/s + 500 WS, 5 min | match p95 < 100 ms | TBD | TBD |
| T3 Burst | 5,000 concurrent matches | 0 double-booking, 0 unhandled 500 | TBD | TBD |
| T4 WS fan-out | 500 connections | 500/500 within 10 s | TBD | n/a |
| T5 Redis outage | stop Redis under load, `DEL routesync:epoch` | recover, 0 double-booking | TBD | TBD |
| T6 Postgres pause | pause Postgres mid-claim | recover, 0 double-booking | TBD | TBD |
| T7 SIGTERM under load | 100 WS open | 100 × 1001, exit 0 within 15 s | TBD | n/a |

Raw results: `docs/benchmarks/raw/`. Summary: `docs/benchmarks/results.md`.

## Design

- [docs/architecture.md](docs/architecture.md): components, data model, state machine, failure modes, verification plan
- [docs/decisions.md](docs/decisions.md): architecture decision records
- [docs/open-questions.md](docs/open-questions.md): resolved questions and defaults

## Limitations

- Single instance. Redis Pub/Sub fan-out is not implemented.
- No admin WebSocket.
- Live driver location push is not implemented.
- Benchmarks are from one machine and are not a production capacity claim.
