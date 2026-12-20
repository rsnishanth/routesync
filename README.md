# RouteSync

RouteSync is a real-time ride-matching service in Go and Gin, backed by Redis and PostgreSQL.

## Status

| Phase | Scope | State |
| :--- | :--- | :--- |
| 1 | Skeleton, config, health endpoints | Done |
| 2 | Schema, migrations, driver registry, auth verification | Done |
| 3 | Location ingestion, Redis geo index, reconciler, rate limiting | Done |
| 4 | Riders, matching, offer lifecycle, reaper | Done |
| 5 | WebSocket hub, single-use tickets, outbox dispatcher | Done |
| 6 | Metrics, container, load and chaos benchmarks | In progress; benchmark results not yet recorded |

Phases 1 to 5 are committed. Phase 6 work is in the working tree and is not committed yet.

## Architecture summary

- Redis holds live driver positions and the geo index. It is advisory: it suggests candidates, it does not decide.
- PostgreSQL is the source of truth for driver status and trips.
- Assignment is one transaction with conditional updates and a partial unique index, so a driver cannot hold two active trips.
- Trip events are written to a transactional outbox and dispatched to WebSocket clients.

## Tech stack

Go, Gin, pgx, go-redis, coder/websocket, golang-migrate, Docker Compose.

## Prerequisites

- Go
- Docker Desktop
- Make, or the PowerShell script `scripts/dev.ps1`

## Quick start

The Makefile and `scripts/dev.ps1` provide the same targets: `up`, `down`, `run`, `test`, `lint`, `tidy`, `migrate`.

```
make up        # start PostgreSQL and Redis via deploy/docker-compose.yml
make migrate   # apply migrations (go run ./cmd/migrate up)
make run       # go run ./cmd/routesync
make test      # go test -v ./...
make lint      # go vet and gofmt check
```

PowerShell equivalent: `./scripts/dev.ps1 up`, `./scripts/dev.ps1 migrate`, `./scripts/dev.ps1 run`, and so on.

`POSTGRES_DSN`, `REDIS_ADDR`, and `AUTH_HMAC_SECRET` (at least 32 bytes) are required to run the service and the migration tool.

Integration tests are skipped unless `ROUTESYNC_TEST_POSTGRES_DSN` and `ROUTESYNC_TEST_REDIS_ADDR` are set.

## Configuration

Copy values from `.env.example`. If other containers already use ports 5432 and 6379, set `POSTGRES_PORT` and `REDIS_PORT` to non-default values and point `POSTGRES_DSN` and `REDIS_ADDR` at them.

## API overview

Routes in `internal/httpapi/router.go`. All `/v1` routes require a bearer token, except `GET /v1/ws`, which uses a single-use ticket.

- Health: `GET /healthz`, `GET /readyz`
- Drivers: `POST /v1/drivers`, `GET /v1/drivers/:id`, `PUT /v1/drivers/:id/availability`, `PUT /v1/drivers/location`
- Riders: `POST /v1/riders`, `GET /v1/riders/:id`
- Trips: `POST /v1/trips`, `GET /v1/trips/active`, `GET /v1/trips/:id`, `POST /v1/trips/:id/accept`, `POST /v1/trips/:id/decline`, `POST /v1/trips/:id/start`, `POST /v1/trips/:id/complete`, `POST /v1/trips/:id/cancel`
- WebSocket: `POST /v1/ws/ticket`, `GET /v1/ws?ticket=<ticket>`

## Design docs

- [docs/architecture.md](docs/architecture.md)
- [docs/decisions.md](docs/decisions.md)
- [docs/open-questions.md](docs/open-questions.md)

## Benchmarks

Results are pending. No benchmark numbers have been recorded yet.

## Known limitations

- Single instance only.
- No Redis Pub/Sub.
- No admin WebSocket.
- Live driver location push is not implemented.
- The Postgres pool acquire cap (150 ms) is part of the uncommitted Phase 6 work and is not in the committed code.
</Content>
