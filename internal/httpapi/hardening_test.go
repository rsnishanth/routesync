package httpapi_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/httpapi"
	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/metrics"
	"github.com/rsnishanth/routesync/internal/observability"
	"github.com/rsnishanth/routesync/internal/rider"
	"github.com/rsnishanth/routesync/internal/trip"
)

func TestHTTPAPI_HardeningAndMetrics(t *testing.T) {
	signer, _ := auth.NewHMACSigner([]byte("0123456789abcdef0123456789abcdef"), 15*time.Minute)
	m := metrics.New()
	rs := &fakeRiderStore{riders: make(map[uuid.UUID]rider.Rider)}

	var seenCtxReqID string
	svc := &fakeTripService{
		createFn: func(ctx context.Context, _ uuid.UUID, _, _ string, _ trip.CreateTripParams) (trip.CreateTripOutcome, error) {
			seenCtxReqID = observability.RequestIDFromContext(ctx)
			return trip.CreateTripOutcome{}, location.ErrRedisUnavailable
		},
	}

	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:           newTestLogger(),
		Postgres:         okPinger(),
		Redis:            okPinger(),
		Verifier:         signer,
		Riders:           rs,
		Trips:            svc,
		LocationIngestor: &noopLocationIngestor{},
		Metrics:          m,
	})

	adminToken, _ := signer.Sign("admin-1", auth.RoleAdmin)
	riderToken, _ := signer.Sign(uuid.NewString(), auth.RoleRider)
	driverToken, _ := signer.Sign(uuid.NewString(), auth.RoleDriver)

	t.Run("typed ErrRedisUnavailable maps to 503 and propagates request_id in context", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/trips", bytes.NewBufferString(`{"pickup_lat":12.97,"pickup_lng":77.59}`))
		req.Header.Set("Authorization", "Bearer "+riderToken)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", uuid.NewString())
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		assertStandardError(t, rec, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE")
		if seenCtxReqID == "" || seenCtxReqID != rec.Header().Get("X-Request-ID") {
			t.Fatalf("expected context request_id %q to match X-Request-ID %q", seenCtxReqID, rec.Header().Get("X-Request-ID"))
		}
	})

	t.Run("oversized location payload returns 413 PAYLOAD_TOO_LARGE", func(t *testing.T) {
		oversized := `[{"lat":12.9,"lng":77.5,"ts":"` + strings.Repeat("a", 150*1024) + `"}]`
		req := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", strings.NewReader(oversized))
		req.Header.Set("Authorization", "Bearer "+driverToken)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		assertStandardError(t, rec, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")
	})

	t.Run("rider email rejects display-name format and normalizes case", func(t *testing.T) {
		badReq := httptest.NewRequest(http.MethodPost, "/v1/riders", bytes.NewBufferString(`{"full_name":"Bob","email":"Bob <bob@example.com>"}`))
		badReq.Header.Set("Authorization", "Bearer "+adminToken)
		badReq.Header.Set("Content-Type", "application/json")
		badRec := httptest.NewRecorder()
		router.ServeHTTP(badRec, badReq)
		assertStandardError(t, badRec, http.StatusBadRequest, "VALIDATION_ERROR")

		okReq := httptest.NewRequest(http.MethodPost, "/v1/riders", bytes.NewBufferString(`{"full_name":"Alice","email":"Alice@Example.COM"}`))
		okReq.Header.Set("Authorization", "Bearer "+adminToken)
		okReq.Header.Set("Content-Type", "application/json")
		okRec := httptest.NewRecorder()
		router.ServeHTTP(okRec, okReq)
		if okRec.Code != http.StatusCreated {
			t.Fatalf("expected 201, got %d", okRec.Code)
		}
		// Duplicate with lowercase must conflict.
		dupReq := httptest.NewRequest(http.MethodPost, "/v1/riders", bytes.NewBufferString(`{"full_name":"Alice 2","email":"alice@example.com"}`))
		dupReq.Header.Set("Authorization", "Bearer "+adminToken)
		dupReq.Header.Set("Content-Type", "application/json")
		dupRec := httptest.NewRecorder()
		router.ServeHTTP(dupRec, dupReq)
		assertStandardError(t, dupRec, http.StatusConflict, "RIDER_EMAIL_EXISTS")
	})
}

type noopLocationIngestor struct{}

func (f *noopLocationIngestor) IngestBatch(context.Context, string, []location.Point) (location.IngestResult, error) {
	return location.IngestResult{}, nil
}
