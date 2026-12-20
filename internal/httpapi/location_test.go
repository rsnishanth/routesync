package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/httpapi"
	"github.com/rsnishanth/routesync/internal/location"
)

type fakeLocationIngestor struct {
	called    bool
	driverID  string
	points    []location.Point
	res       location.IngestResult
	err       error
	callCount int
}

func (f *fakeLocationIngestor) IngestBatch(_ context.Context, driverID string, points []location.Point) (location.IngestResult, error) {
	f.called = true
	f.callCount++
	f.driverID = driverID
	f.points = points
	if f.err != nil {
		return location.IngestResult{}, f.err
	}
	return f.res, nil
}

func newLocationTestRouter(t *testing.T, ingestor httpapi.LocationIngestor, rl *httpapi.DriverRateLimiter, maxBatch int) (http.Handler, *auth.HMACSigner) {
	t.Helper()
	signer, err := auth.NewHMACSigner([]byte("0123456789abcdef0123456789abcdef"), 15*time.Minute)
	if err != nil {
		t.Fatalf("init signer: %v", err)
	}
	r := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:           newTestLogger(),
		Postgres:         okPinger(),
		Redis:            okPinger(),
		Verifier:         signer,
		LocationIngestor: ingestor,
		RateLimiter:      rl,
		LocationMaxBatch: maxBatch,
	})
	return r, signer
}

func TestLocationAPI_AuthAndRoles(t *testing.T) {
	ing := &fakeLocationIngestor{}
	router, signer := newLocationTestRouter(t, ing, nil, 50)
	riderToken, _ := signer.Sign("rider-1", auth.RoleRider)
	adminToken, _ := signer.Sign("admin-1", auth.RoleAdmin)
	payload := `[{"lat":12.9716,"lng":77.5946,"ts":"2026-12-20T05:00:00Z"}]`

	t.Run("missing token returns 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", bytes.NewBufferString(payload))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		assertStandardError(t, rec, http.StatusUnauthorized, "UNAUTHORIZED")
	})

	t.Run("rider token returns 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", bytes.NewBufferString(payload))
		req.Header.Set("Authorization", "Bearer "+riderToken)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		assertStandardError(t, rec, http.StatusForbidden, "FORBIDDEN")
	})

	t.Run("admin token returns 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", bytes.NewBufferString(payload))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		assertStandardError(t, rec, http.StatusForbidden, "FORBIDDEN")
	})

	if ing.called {
		t.Fatal("ingestor must not be called on rejected auth/role requests")
	}
}

func TestLocationAPI_ValidationAndBatchLimit(t *testing.T) {
	driverID := uuid.NewString()
	cases := []struct {
		name     string
		body     string
		wantCode string
	}{
		{name: "empty array", body: `[]`, wantCode: "VALIDATION_ERROR"},
		{name: "object instead of array", body: `{"lat":12,"lng":77,"ts":"2026-12-20T05:00:00Z"}`, wantCode: "VALIDATION_ERROR"},
		{name: "lat above 90", body: `[{"lat":91,"lng":77,"ts":"2026-12-20T05:00:00Z"}]`, wantCode: "VALIDATION_ERROR"},
		{name: "lat below -90", body: `[{"lat":-90.1,"lng":77,"ts":"2026-12-20T05:00:00Z"}]`, wantCode: "VALIDATION_ERROR"},
		{name: "lng above 180", body: `[{"lat":12,"lng":181,"ts":"2026-12-20T05:00:00Z"}]`, wantCode: "VALIDATION_ERROR"},
		{name: "lng below -180", body: `[{"lat":12,"lng":-180.5,"ts":"2026-12-20T05:00:00Z"}]`, wantCode: "VALIDATION_ERROR"},
		{name: "missing lat", body: `[{"lng":77,"ts":"2026-12-20T05:00:00Z"}]`, wantCode: "VALIDATION_ERROR"},
		{name: "missing lng", body: `[{"lat":12,"ts":"2026-12-20T05:00:00Z"}]`, wantCode: "VALIDATION_ERROR"},
		{name: "missing ts", body: `[{"lat":12,"lng":77}]`, wantCode: "VALIDATION_ERROR"},
		{name: "bad ts format", body: `[{"lat":12,"lng":77,"ts":"not-a-timestamp"}]`, wantCode: "VALIDATION_ERROR"},
		{name: "one bad point rejects whole batch", body: `[{"lat":12,"lng":77,"ts":"2026-12-20T05:00:00Z"},{"lat":91,"lng":77,"ts":"2026-12-20T05:00:01Z"}]`, wantCode: "VALIDATION_ERROR"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ing := &fakeLocationIngestor{}
			router, signer := newLocationTestRouter(t, ing, nil, 50)
			token, _ := signer.Sign(driverID, auth.RoleDriver)

			req := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", bytes.NewBufferString(tc.body))
			req.Header.Set("Authorization", "Bearer "+token)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			assertStandardError(t, rec, http.StatusBadRequest, tc.wantCode)
			if ing.called {
				t.Fatalf("expected ingestor not to be called for %s", tc.name)
			}
		})
	}

	t.Run("batch of 51 returns BATCH_TOO_LARGE", func(t *testing.T) {
		ing := &fakeLocationIngestor{}
		router, signer := newLocationTestRouter(t, ing, nil, 50)
		token, _ := signer.Sign(driverID, auth.RoleDriver)

		buf := bytes.NewBufferString("[")
		for i := 0; i < 51; i++ {
			if i > 0 {
				buf.WriteByte(',')
			}
			fmt.Fprintf(buf, `{"lat":12.97,"lng":77.59,"ts":"2026-12-20T05:00:%02dZ"}`, i)
		}
		buf.WriteByte(']')

		req := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", buf)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		assertStandardError(t, rec, http.StatusBadRequest, "BATCH_TOO_LARGE")
		if ing.called {
			t.Fatal("ingestor must not be called when batch exceeds limit")
		}
	})
}

func TestLocationAPI_SuccessRateLimitAndRedisError(t *testing.T) {
	driverID := uuid.NewString()
	ing := &fakeLocationIngestor{
		res: location.IngestResult{Accepted: 2, DroppedOutOfOrder: 1},
	}
	rl := httpapi.NewDriverRateLimiter(2, 2)
	router, signer := newLocationTestRouter(t, ing, rl, 50)
	token, _ := signer.Sign(driverID, auth.RoleDriver)

	payload := `[
		{"lat":12.97,"lng":77.59,"ts":"2026-12-20T05:00:01Z"},
		{"lat":12.98,"lng":77.60,"ts":"2026-12-20T05:00:02Z"},
		{"lat":12.96,"lng":77.58,"ts":"2026-12-20T05:00:00Z"}
	]`

	req := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", bytes.NewBufferString(payload))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	if ing.driverID != driverID {
		t.Fatalf("expected driverID from token %q, got %q", driverID, ing.driverID)
	}
	var got location.IngestResult
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode 202 body: %v", err)
	}
	if got.Accepted != 2 || got.DroppedOutOfOrder != 1 {
		t.Fatalf("unexpected 202 counts: %+v", got)
	}

	// Second call fails with Redis error -> 503 REDIS_UNAVAILABLE
	ing.err = errors.New("redis unavailable")
	req2 := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", bytes.NewBufferString(payload))
	req2.Header.Set("Authorization", "Bearer "+token)
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, req2)
	assertStandardError(t, rec2, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE")

	// Third immediate call hits burst=2 -> 429 RATE_LIMITED
	req3 := httptest.NewRequest(http.MethodPut, "/v1/drivers/location", bytes.NewBufferString(payload))
	req3.Header.Set("Authorization", "Bearer "+token)
	rec3 := httptest.NewRecorder()
	router.ServeHTTP(rec3, req3)
	assertStandardError(t, rec3, http.StatusTooManyRequests, "RATE_LIMITED")
}
