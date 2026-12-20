package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/httpapi"
)

type stdErrorEnvelope struct {
	Error struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		RequestID string `json:"request_id"`
	} `json:"error"`
}

type fakeDriverStore struct {
	drivers map[uuid.UUID]driver.Driver
}

func newFakeDriverStore() *fakeDriverStore {
	return &fakeDriverStore{drivers: make(map[uuid.UUID]driver.Driver)}
}

func (f *fakeDriverStore) Create(_ context.Context, p driver.CreateParams) (driver.Driver, error) {
	for _, d := range f.drivers {
		if d.VehiclePlate == p.VehiclePlate {
			return driver.Driver{}, driver.ErrAlreadyExists
		}
	}
	now := time.Now().UTC()
	d := driver.Driver{
		ID:                 uuid.New(),
		FullName:           p.FullName,
		VehiclePlate:       p.VehiclePlate,
		AvailabilityStatus: driver.StatusOffline,
		Version:            1,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	f.drivers[d.ID] = d
	return d, nil
}

func (f *fakeDriverStore) GetByID(_ context.Context, id uuid.UUID) (driver.Driver, error) {
	d, ok := f.drivers[id]
	if !ok {
		return driver.Driver{}, driver.ErrNotFound
	}
	return d, nil
}

func (f *fakeDriverStore) SetAvailability(_ context.Context, id uuid.UUID, status driver.AvailabilityStatus) (driver.Driver, error) {
	d, ok := f.drivers[id]
	if !ok {
		return driver.Driver{}, driver.ErrNotFound
	}
	if d.AvailabilityStatus == driver.StatusOnTrip {
		return driver.Driver{}, driver.ErrInvalidTransition
	}
	d.AvailabilityStatus = status
	d.Version++
	f.drivers[id] = d
	return d, nil
}

func newDriverTestRouter(t *testing.T) (http.Handler, *fakeDriverStore, *auth.HMACSigner) {
	t.Helper()
	signer, err := auth.NewHMACSigner([]byte("0123456789abcdef0123456789abcdef"), 15*time.Minute)
	if err != nil {
		t.Fatalf("init signer: %v", err)
	}
	store := newFakeDriverStore()
	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:   newTestLogger(),
		Postgres: okPinger(),
		Redis:    okPinger(),
		Verifier: signer,
		Drivers:  store,
	})
	return router, store, signer
}

func assertStandardError(t *testing.T, rec *httptest.ResponseRecorder, wantCode int, wantErrCode string) {
	t.Helper()
	if rec.Code != wantCode {
		t.Fatalf("expected HTTP %d, got %d: %s", wantCode, rec.Code, rec.Body.String())
	}
	var env stdErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("invalid error JSON: %v (%s)", err, rec.Body.String())
	}
	if env.Error.Code != wantErrCode {
		t.Errorf("expected error.code=%q, got %q", wantErrCode, env.Error.Code)
	}
	if env.Error.Message == "" {
		t.Errorf("expected non-empty error.message")
	}
	headerReqID := rec.Header().Get("X-Request-ID")
	if headerReqID == "" || env.Error.RequestID != headerReqID {
		t.Errorf("expected error.request_id (%q) to match X-Request-ID (%q)", env.Error.RequestID, headerReqID)
	}
}

func TestDriversAPI_AuthAndRoles(t *testing.T) {
	router, _, signer := newDriverTestRouter(t)
	riderToken, _ := signer.Sign("rider-1", auth.RoleRider)
	driverToken, _ := signer.Sign(uuid.NewString(), auth.RoleDriver)
	adminToken, _ := signer.Sign("admin-1", auth.RoleAdmin)

	t.Run("missing token returns 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/drivers", bytes.NewBufferString(`{"full_name":"A","vehicle_plate":"KA01"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		assertStandardError(t, rec, http.StatusUnauthorized, "UNAUTHORIZED")
	})

	t.Run("rider token on POST /v1/drivers returns 403 and ignores client X-Request-ID", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/drivers", bytes.NewBufferString(`{"full_name":"A","vehicle_plate":"KA01"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+riderToken)
		req.Header.Set("X-Request-ID", "client-supplied-id")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		assertStandardError(t, rec, http.StatusForbidden, "FORBIDDEN")
		gotReqID := rec.Header().Get("X-Request-ID")
		if gotReqID == "client-supplied-id" {
			t.Errorf("expected client X-Request-ID to be ignored")
		}
		if parsed, err := uuid.Parse(gotReqID); err != nil || parsed.Version() != 4 {
			t.Errorf("expected server-generated UUIDv4 X-Request-ID, got %q (err=%v)", gotReqID, err)
		}
	})

	t.Run("driver cannot create driver", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/drivers", bytes.NewBufferString(`{"full_name":"A","vehicle_plate":"KA01"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+driverToken)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		assertStandardError(t, rec, http.StatusForbidden, "FORBIDDEN")
	})

	t.Run("admin create -> get -> availability -> on_trip conflict", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/drivers", bytes.NewBufferString(`{"full_name":"Ravi","vehicle_plate":"KA01AB1234"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+adminToken)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
		}
		var created driver.Driver
		if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
			t.Fatalf("decode created driver: %v", err)
		}

		// GET driver with own driver token succeeds
		ownToken, _ := signer.Sign(created.ID.String(), auth.RoleDriver)
		getReq := httptest.NewRequest(http.MethodGet, "/v1/drivers/"+created.ID.String(), nil)
		getReq.Header.Set("Authorization", "Bearer "+ownToken)
		getRec := httptest.NewRecorder()
		router.ServeHTTP(getRec, getReq)
		if getRec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", getRec.Code, getRec.Body.String())
		}

		// GET driver with different driver token returns 403
		otherGet := httptest.NewRequest(http.MethodGet, "/v1/drivers/"+created.ID.String(), nil)
		otherGet.Header.Set("Authorization", "Bearer "+driverToken)
		otherRec := httptest.NewRecorder()
		router.ServeHTTP(otherRec, otherGet)
		assertStandardError(t, otherRec, http.StatusForbidden, "FORBIDDEN")

		// PUT availability AVAILABLE -> 200
		availReq := httptest.NewRequest(http.MethodPut, "/v1/drivers/"+created.ID.String()+"/availability", bytes.NewBufferString(`{"status":"AVAILABLE"}`))
		availReq.Header.Set("Content-Type", "application/json")
		availReq.Header.Set("Authorization", "Bearer "+ownToken)
		availRec := httptest.NewRecorder()
		router.ServeHTTP(availRec, availReq)
		if availRec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", availRec.Code, availRec.Body.String())
		}
	})
}

func TestDriversAPI_OnTripConflict(t *testing.T) {
	router, store, signer := newDriverTestRouter(t)
	created, _ := store.Create(context.Background(), driver.CreateParams{FullName: "Priya", VehiclePlate: "KA02CD5678"})
	created.AvailabilityStatus = driver.StatusOnTrip
	tripID := uuid.New()
	created.ActiveTripID = &tripID
	store.drivers[created.ID] = created

	adminToken, _ := signer.Sign("admin-1", auth.RoleAdmin)
	req := httptest.NewRequest(http.MethodPut, "/v1/drivers/"+created.ID.String()+"/availability", bytes.NewBufferString(`{"status":"AVAILABLE"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+adminToken)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assertStandardError(t, rec, http.StatusConflict, "DRIVER_ON_TRIP")
}

func TestDriversAPI_StatusMustBeExactUppercase(t *testing.T) {
	router, store, signer := newDriverTestRouter(t)
	created, _ := store.Create(context.Background(), driver.CreateParams{FullName: "Case Test", VehiclePlate: "KA03EF9012"})
	adminToken, _ := signer.Sign("admin-1", auth.RoleAdmin)

	for _, bad := range []string{`{"status":"available"}`, `{"status":"offline"}`, `{"status":" AVAILABLE "}`, `{"status":"Available"}`} {
		t.Run(bad, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/v1/drivers/"+created.ID.String()+"/availability", bytes.NewBufferString(bad))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+adminToken)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			assertStandardError(t, rec, http.StatusBadRequest, "INVALID_STATUS")
		})
	}
}

type failingAvailSync struct{}

func (failingAvailSync) SyncAvailability(_ context.Context, _ uuid.UUID, _ driver.AvailabilityStatus) error {
	return errors.New("redis down")
}

func TestDriversAPI_AvailabilityRedisFailureReturns503AndKeepsPGCommit(t *testing.T) {
	signer, err := auth.NewHMACSigner([]byte("0123456789abcdef0123456789abcdef"), 15*time.Minute)
	if err != nil {
		t.Fatalf("init signer: %v", err)
	}
	store := newFakeDriverStore()
	created, _ := store.Create(context.Background(), driver.CreateParams{FullName: "Redis Fail", VehiclePlate: "KA04GH3456"})

	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:    newTestLogger(),
		Postgres:  okPinger(),
		Redis:     okPinger(),
		Verifier:  signer,
		Drivers:   store,
		AvailSync: failingAvailSync{},
	})

	adminToken, _ := signer.Sign("admin-1", auth.RoleAdmin)
	req := httptest.NewRequest(http.MethodPut, "/v1/drivers/"+created.ID.String()+"/availability", bytes.NewBufferString(`{"status":"AVAILABLE"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+adminToken)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assertStandardError(t, rec, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE")

	// PostgreSQL change must remain committed.
	stored, err := store.GetByID(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("get stored driver: %v", err)
	}
	if stored.AvailabilityStatus != driver.StatusAvailable {
		t.Fatalf("expected PG status to remain AVAILABLE, got %s", stored.AvailabilityStatus)
	}
}
