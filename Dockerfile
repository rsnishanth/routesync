# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/routesync ./cmd/routesync \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/migrate ./cmd/migrate

FROM alpine:3.21
RUN addgroup -S routesync && adduser -S -G routesync routesync
USER routesync:routesync

WORKDIR /app
COPY --from=builder /out/routesync /routesync
COPY --from=builder /out/migrate /migrate
COPY --from=builder /src/migrations /app/migrations

EXPOSE 8080 9090
ENTRYPOINT ["/routesync"]
