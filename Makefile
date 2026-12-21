.PHONY: up down run test test-race test-integration lint tidy migrate bench-t1 bench-t2 bench-t3 bench-t4 bench-t5 bench-t6 bench-t7

COMPOSE := docker compose -f deploy/docker-compose.yml
BASE_URL ?= http://127.0.0.1:8080
METRICS_URL ?= http://127.0.0.1:9090
RESULTS_DIR ?= docs/benchmarks/raw

up:
	$(COMPOSE) up -d --wait

down:
	$(COMPOSE) down

run:
	go run ./cmd/routesync

test:
	go test -v ./...

test-race:
	go test -race -v ./...

test-integration:
ifeq ($(OS),Windows_NT)
	@powershell -NoProfile -Command "if (-not $$env:ROUTESYNC_TEST_POSTGRES_DSN -or -not $$env:ROUTESYNC_TEST_REDIS_ADDR) { Write-Error 'Set ROUTESYNC_TEST_POSTGRES_DSN and ROUTESYNC_TEST_REDIS_ADDR'; exit 1 }; go test -v -p 1 ./..."
else
	@test -n "$$ROUTESYNC_TEST_POSTGRES_DSN" && test -n "$$ROUTESYNC_TEST_REDIS_ADDR" || (echo "Set ROUTESYNC_TEST_POSTGRES_DSN and ROUTESYNC_TEST_REDIS_ADDR" && exit 1)
	go test -v -p 1 ./...
endif

lint:
	go vet ./...
ifeq ($(OS),Windows_NT)
	@powershell -NoProfile -Command "$$f = gofmt -l .; if ($$f) { Write-Host 'gofmt needed on:'; Write-Host $$f; exit 1 }"
else
	@unformatted="$$(gofmt -l .)"; \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt needed on:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi
endif

tidy:
	go mod tidy

migrate:
	go run ./cmd/migrate up

bench-t1:
	go run ./cmd/loadtest -profile t1 -base-url $(BASE_URL) -metrics-url $(METRICS_URL) -out $(RESULTS_DIR)/t1.json

bench-t2:
	go run ./cmd/loadtest -profile t2 -base-url $(BASE_URL) -metrics-url $(METRICS_URL) -out $(RESULTS_DIR)/t2.json

bench-t3:
	go run ./cmd/loadtest -profile t3 -base-url $(BASE_URL) -metrics-url $(METRICS_URL) -out $(RESULTS_DIR)/t3.json

bench-t4:
	go run ./cmd/loadtest -profile t4 -base-url $(BASE_URL) -metrics-url $(METRICS_URL) -out $(RESULTS_DIR)/t4.json

bench-t5:
	go run ./scripts/chaos -scenario t5 -base-url $(BASE_URL) -metrics-url $(METRICS_URL) -out $(RESULTS_DIR)/t5.json

bench-t6:
	go run ./scripts/chaos -scenario t6 -base-url $(BASE_URL) -metrics-url $(METRICS_URL) -out $(RESULTS_DIR)/t6.json

bench-t7:
	go run ./cmd/loadtest -profile t7 -base-url $(BASE_URL) -metrics-url $(METRICS_URL) -out $(RESULTS_DIR)/t7.json
