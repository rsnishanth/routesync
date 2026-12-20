package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/httpapi"
	"github.com/rsnishanth/routesync/internal/rider"
	"github.com/rsnishanth/routesync/internal/trip"
)

type fakeRiderStore struct {
	riders map[uuid.UUID]rider.Rider
}

func (f *fakeRiderStore) Create(_ context.Context, p rider.CreateParams) (rider.Rider, error) {
	for _, r := range f.riders {
		if r.Email == p.Email {
			return rider.Rider{}, rider.ErrAlreadyExists
		}
	}
	r := rider.Rider{
		ID:        uuid.New(),
		FullName:  p.FullName,
		Email:     p.Email,
		CreatedAt: time.Now().UTC(),
	}
	f.riders[r.ID] = r
	return r, nil
}

func (f *fakeRiderStore) GetByID(_ context.Context, id uuid.UUID) (rider.Rider, error) {
	r, ok := f.riders[id]
	if !ok {
		return rider.Rider{}, rider.ErrNotFound
	}
	return r, nil
}

type fakeTripService struct {
	createFn func(ctx context.Context, riderID uuid.UUID, idemKey, reqID string, p trip.CreateTripParams) (trip.CreateTripOutcome, error)
	getFn    func(ctx context.Context, tripID uuid.UUID) (trip.Trip, error)
}

func (f *fakeTripService) CreateTrip(ctx context.Context, riderID uuid.UUID, idemKey, reqID string, p trip.CreateTripParams) (trip.CreateTripOutcome, error) {
	return f.createFn(ctx, riderID, idemKey, reqID, p)
}
func (f *fakeTripService) GetByID(ctx context.Context, tripID uuid.UUID) (trip.Trip, error) {
	if f.getFn != nil {
		return f.getFn(ctx, tripID)
	}
	return trip.Trip{}, trip.ErrNotFound
}
func (f *fakeTripService) GetActiveForRider(context.Context, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, trip.ErrNotFound
}
func (f *fakeTripService) GetActiveForDriver(context.Context, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, trip.ErrNotFound
}
func (f *fakeTripService) AcceptOffer(context.Context, uuid.UUID, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, trip.ErrOfferExpired
}
func (f *fakeTripService) DeclineOffer(context.Context, uuid.UUID, uuid.UUID) (trip.Trip, error, error) {
	return trip.Trip{}, trip.ErrInvalidTripState, nil
}
func (f *fakeTripService) StartTrip(context.Context, uuid.UUID, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, trip.ErrInvalidTripState
}
func (f *fakeTripService) CompleteTrip(context.Context, uuid.UUID, uuid.UUID) (trip.Trip, error, error) {
	return trip.Trip{}, trip.ErrInvalidTripState, nil
}
func (f *fakeTripService) CancelTrip(context.Context, uuid.UUID, uuid.UUID, string) (trip.Trip, error, error) {
	return trip.Trip{}, trip.ErrInvalidTripState, nil
}

func TestRidersAPI_AuthAndValidation(t *testing.T) {
	signer, _ := auth.NewHMACSigner([]byte("0123456789abcdef0123456789abcdef"), 15*time.Minute)
	rs := &fakeRiderStore{riders: make(map[uuid.UUID]rider.Rider)}
	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:   newTestLogger(),
		Postgres: okPinger(),
		Redis:    okPinger(),
		Verifier: signer,
		Riders:   rs,
	})

	adminToken, _ := signer.Sign("admin-1", auth.RoleAdmin)
	driverToken, _ := signer.Sign(uuid.NewString(), auth.RoleDriver)

	// Driver cannot create rider.
	req := httptest.NewRequest(http.MethodPost, "/v1/riders", bytes.NewBufferString(`{"full_name":"A","email":"a@example.test"}`))
	req.Header.Set("Authorization", "Bearer "+driverToken)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	assertStandardError(t, rec, http.StatusForbidden, "FORBIDDEN")

	// Admin creates rider -> 201.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/riders", bytes.NewBufferString(`{"full_name":"Ananya","email":"ananya@example.test"}`))
	req2.Header.Set("Authorization", "Bearer "+adminToken)
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec2.Code, rec2.Body.String())
	}
	var created rider.Rider
	_ = json.Unmarshal(rec2.Body.Bytes(), &created)

	// Rider reads own record -> 200.
	ownToken, _ := signer.Sign(created.ID.String(), auth.RoleRider)
	req3 := httptest.NewRequest(http.MethodGet, "/v1/riders/"+created.ID.String(), nil)
	req3.Header.Set("Authorization", "Bearer "+ownToken)
	rec3 := httptest.NewRecorder()
	router.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec3.Code)
	}

	// Different rider cannot read -> 403.
	otherToken, _ := signer.Sign(uuid.NewString(), auth.RoleRider)
	req4 := httptest.NewRequest(http.MethodGet, "/v1/riders/"+created.ID.String(), nil)
	req4.Header.Set("Authorization", "Bearer "+otherToken)
	rec4 := httptest.NewRecorder()
	router.ServeHTTP(rec4, req4)
	assertStandardError(t, rec4, http.StatusForbidden, "FORBIDDEN")
}

func TestTripsAPI_LoadShedding(t *testing.T) {
	signer, _ := auth.NewHMACSigner([]byte("0123456789abcdef0123456789abcdef"), 15*time.Minute)
	release := make(chan struct{})
	svc := &fakeTripService{
		createFn: func(ctx context.Context, riderID uuid.UUID, idemKey, reqID string, p trip.CreateTripParams) (trip.CreateTripOutcome, error) {
			<-release
			return trip.CreateTripOutcome{
				ResponseStatus: http.StatusCreated,
				Trip: trip.Trip{
					ID:      uuid.New(),
					RiderID: riderID,
					Status:  trip.StatusMatched,
				},
			}, nil
		},
	}

	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:             newTestLogger(),
		Postgres:           okPinger(),
		Redis:              okPinger(),
		Verifier:           signer,
		Trips:              svc,
		MaxInflightMatches: 2,
	})

	const total = 10
	statuses := make([]int, total)
	var wg sync.WaitGroup
	wg.Add(total)
	for i := 0; i < total; i++ {
		go func(idx int) {
			defer wg.Done()
			token, _ := signer.Sign(uuid.NewString(), auth.RoleRider)
			body := `{"pickup_lat":12.97,"pickup_lng":77.59}`
			req := httptest.NewRequest(http.MethodPost, "/v1/trips", bytes.NewBufferString(body))
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", uuid.NewString())
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			statuses[idx] = rec.Code
		}(i)
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	var created, shed int
	for _, code := range statuses {
		switch code {
		case http.StatusCreated:
			created++
		case http.StatusServiceUnavailable:
			shed++
		default:
			t.Fatalf("unexpected status %d", code)
		}
	}
	if created != 2 || shed != 8 {
		t.Fatalf("expected 2 created and 8 shed (503), got created=%d shed=%d", created, shed)
	}
}

func TestTripsAPI_ValidationAndOfferExpired(t *testing.T) {
	signer, _ := auth.NewHMACSigner([]byte("0123456789abcdef0123456789abcdef"), 15*time.Minute)
	svc := &fakeTripService{
		createFn: func(context.Context, uuid.UUID, string, string, trip.CreateTripParams) (trip.CreateTripOutcome, error) {
			return trip.CreateTripOutcome{}, trip.ErrIdempotencyKeyReused
		},
	}
	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:   newTestLogger(),
		Postgres: okPinger(),
		Redis:    okPinger(),
		Verifier: signer,
		Trips:    svc,
	})

	riderToken, _ := signer.Sign(uuid.NewString(), auth.RoleRider)
	driverToken, _ := signer.Sign(uuid.NewString(), auth.RoleDriver)

	// Missing Idempotency-Key -> 400 VALIDATION_ERROR.
	req := httptest.NewRequest(http.MethodPost, "/v1/trips", bytes.NewBufferString(`{"pickup_lat":12.97,"pickup_lng":77.59}`))
	req.Header.Set("Authorization", "Bearer "+riderToken)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	assertStandardError(t, rec, http.StatusBadRequest, "VALIDATION_ERROR")

	// Reused key -> 422 IDEMPOTENCY_KEY_REUSED.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/trips", bytes.NewBufferString(`{"pickup_lat":12.97,"pickup_lng":77.59}`))
	req2.Header.Set("Authorization", "Bearer "+riderToken)
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Idempotency-Key", "idem-1")
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, req2)
	assertStandardError(t, rec2, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED")

	// Expired offer -> 409 OFFER_EXPIRED.
	req3 := httptest.NewRequest(http.MethodPost, "/v1/trips/"+uuid.NewString()+"/accept", nil)
	req3.Header.Set("Authorization", "Bearer "+driverToken)
	rec3 := httptest.NewRecorder()
	router.ServeHTTP(rec3, req3)
	assertStandardError(t, rec3, http.StatusConflict, "OFFER_EXPIRED")
}
