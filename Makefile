.PHONY: up down run test lint tidy migrate

COMPOSE := docker compose -f deploy/docker-compose.yml

up:
	$(COMPOSE) up -d --wait

down:
	$(COMPOSE) down

run:
	go run ./cmd/routesync

test:
	go test -v ./...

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
