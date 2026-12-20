package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/rsnishanth/routesync/internal/httpapi"
)

type readyBody struct {
	Status       string            `json:"status"`
	Failed       []string          `json:"failed"`
	Dependencies map[string]string `json:"dependencies"`
}

func newTestLogger() *slog.Logger {
	var buf bytes.Buffer
	return slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func okPinger() httpapi.Pinger {
	return httpapi.PingerFunc(func(context.Context) error { return nil })
}

func failPinger(err error) httpapi.Pinger {
	return httpapi.PingerFunc(func(context.Context) error { return err })
}

func TestHealthz(t *testing.T) {
	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:   newTestLogger(),
		Postgres: failPinger(errors.New("down")),
		Redis:    failPinger(errors.New("down")),
	})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Fatalf("expected X-Request-ID header to be set")
	}

	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid json response: %v", err)
	}
	if body["status"] != "ok" {
		t.Fatalf("expected status=ok, got %q", body["status"])
	}
}

func TestReadyz(t *testing.T) {
	tests := []struct {
		name       string
		pg         httpapi.Pinger
		redis      httpapi.Pinger
		wantCode   int
		wantStatus string
		wantFailed []string
	}{
		{
			name:       "all healthy",
			pg:         okPinger(),
			redis:      okPinger(),
			wantCode:   http.StatusOK,
			wantStatus: "ok",
		},
		{
			name:       "redis unavailable",
			pg:         okPinger(),
			redis:      failPinger(errors.New("connection refused")),
			wantCode:   http.StatusServiceUnavailable,
			wantStatus: "unavailable",
			wantFailed: []string{"redis"},
		},
		{
			name:       "postgres unavailable",
			pg:         failPinger(errors.New("connection refused")),
			redis:      okPinger(),
			wantCode:   http.StatusServiceUnavailable,
			wantStatus: "unavailable",
			wantFailed: []string{"postgres"},
		},
		{
			name:       "both unavailable",
			pg:         failPinger(errors.New("pg down")),
			redis:      failPinger(errors.New("redis down")),
			wantCode:   http.StatusServiceUnavailable,
			wantStatus: "unavailable",
			wantFailed: []string{"postgres", "redis"},
		},
		{
			name: "redis exceeds 1s timeout",
			pg:   okPinger(),
			redis: httpapi.PingerFunc(func(ctx context.Context) error {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(3 * time.Second):
					return nil
				}
			}),
			wantCode:   http.StatusServiceUnavailable,
			wantStatus: "unavailable",
			wantFailed: []string{"redis"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			router := httpapi.NewRouter(httpapi.RouterDeps{
				Logger:   newTestLogger(),
				Postgres: tc.pg,
				Redis:    tc.redis,
			})

			req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("expected status %d, got %d (%s)", tc.wantCode, rec.Code, rec.Body.String())
			}

			var body readyBody
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("invalid json response: %v", err)
			}
			if body.Status != tc.wantStatus {
				t.Errorf("expected body status %q, got %q", tc.wantStatus, body.Status)
			}
			if !slices.Equal(body.Failed, tc.wantFailed) {
				t.Errorf("expected failed=%v, got %v", tc.wantFailed, body.Failed)
			}
		})
	}
}
