package trip_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/trip"
)

type stubTripStore struct {
	lookupFn          func(ctx context.Context, riderID uuid.UUID, key string) (trip.IdempotencyRecord, bool, error)
	claimInitialFn    func(ctx context.Context, tripID, riderID uuid.UUID, p trip.CreateTripParams, key, hash string, cands []location.Candidate, offerTTL, idemTTL time.Duration) (trip.Trip, bool, error)
	recordNoDriverFn  func(ctx context.Context, tripID, riderID uuid.UUID, p trip.CreateTripParams, key, hash string, body json.RawMessage, idemTTL time.Duration) error
	rematchClaimFn    func(ctx context.Context, tripID uuid.UUID, cands []location.Candidate, offerTTL time.Duration) (trip.Trip, bool, error)
	markRematchNoneFn func(ctx context.Context, tripID uuid.UUID, reason string) (trip.Trip, bool, error)
	listExpiredFn     func(ctx context.Context, limit int) ([]uuid.UUID, error)
	listStaleReqFn    func(ctx context.Context, staleAfter time.Duration, limit int) ([]trip.Trip, error)
	expireOfferFn     func(ctx context.Context, tripID uuid.UUID) (trip.TransitionResult, bool, error)
	declineOfferFn    func(ctx context.Context, tripID, driverID uuid.UUID) (trip.TransitionResult, error)
}

func (s *stubTripStore) LookupIdempotency(ctx context.Context, r uuid.UUID, k string) (trip.IdempotencyRecord, bool, error) {
	if s.lookupFn != nil {
		return s.lookupFn(ctx, r, k)
	}
	return trip.IdempotencyRecord{}, false, nil
}
func (s *stubTripStore) ClaimInitialTrip(ctx context.Context, tid, rid uuid.UUID, p trip.CreateTripParams, k, h string, c []location.Candidate, o, i time.Duration) (trip.Trip, bool, error) {
	if s.claimInitialFn != nil {
		return s.claimInitialFn(ctx, tid, rid, p, k, h, c, o, i)
	}
	return trip.Trip{}, false, nil
}
func (s *stubTripStore) RecordNoDriverFound(ctx context.Context, tid, rid uuid.UUID, p trip.CreateTripParams, k, h string, b json.RawMessage, i time.Duration) error {
	if s.recordNoDriverFn != nil {
		return s.recordNoDriverFn(ctx, tid, rid, p, k, h, b, i)
	}
	return nil
}
func (s *stubTripStore) RematchClaim(ctx context.Context, tid uuid.UUID, c []location.Candidate, o time.Duration) (trip.Trip, bool, error) {
	if s.rematchClaimFn != nil {
		return s.rematchClaimFn(ctx, tid, c, o)
	}
	return trip.Trip{}, false, nil
}
func (s *stubTripStore) MarkRematchNoDriverFound(ctx context.Context, tid uuid.UUID, reason string) (trip.Trip, bool, error) {
	if s.markRematchNoneFn != nil {
		return s.markRematchNoneFn(ctx, tid, reason)
	}
	return trip.Trip{ID: tid, Status: trip.StatusNoDriverFound}, true, nil
}
func (s *stubTripStore) GetByID(context.Context, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, trip.ErrNotFound
}
func (s *stubTripStore) GetActiveForRider(context.Context, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, trip.ErrNotFound
}
func (s *stubTripStore) GetActiveForDriver(context.Context, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, trip.ErrNotFound
}
func (s *stubTripStore) AcceptOffer(context.Context, uuid.UUID, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, nil
}
func (s *stubTripStore) DeclineOffer(ctx context.Context, tid, did uuid.UUID) (trip.TransitionResult, error) {
	if s.declineOfferFn != nil {
		return s.declineOfferFn(ctx, tid, did)
	}
	return trip.TransitionResult{}, nil
}
func (s *stubTripStore) StartTrip(context.Context, uuid.UUID, uuid.UUID) (trip.Trip, error) {
	return trip.Trip{}, nil
}
func (s *stubTripStore) CompleteTrip(context.Context, uuid.UUID, uuid.UUID) (trip.TransitionResult, error) {
	return trip.TransitionResult{}, nil
}
func (s *stubTripStore) CancelTrip(context.Context, uuid.UUID, uuid.UUID, string) (trip.TransitionResult, error) {
	return trip.TransitionResult{}, nil
}
func (s *stubTripStore) ListExpiredOfferIDs(ctx context.Context, limit int) ([]uuid.UUID, error) {
	if s.listExpiredFn != nil {
		return s.listExpiredFn(ctx, limit)
	}
	return nil, nil
}
func (s *stubTripStore) ListStaleRequestedTrips(ctx context.Context, staleAfter time.Duration, limit int) ([]trip.Trip, error) {
	if s.listStaleReqFn != nil {
		return s.listStaleReqFn(ctx, staleAfter, limit)
	}
	return nil, nil
}
func (s *stubTripStore) ExpireOffer(ctx context.Context, tid uuid.UUID) (trip.TransitionResult, bool, error) {
	if s.expireOfferFn != nil {
		return s.expireOfferFn(ctx, tid)
	}
	return trip.TransitionResult{}, false, nil
}
func (s *stubTripStore) CleanupExpiredIdempotencyKeys(context.Context, int) (int64, error) {
	return 0, nil
}

type stubRedisMatcher struct {
	findFn      func(ctx context.Context, lat, lng, radiusKM float64, count int, staleTTL time.Duration) ([]location.Candidate, error)
	claimedIDs  []uuid.UUID
	releasedIDs []uuid.UUID
	timedOutIDs []uuid.UUID
}

func (r *stubRedisMatcher) FindCandidates(ctx context.Context, lat, lng, radiusKM float64, count int, staleTTL time.Duration) ([]location.Candidate, error) {
	if r.findFn != nil {
		return r.findFn(ctx, lat, lng, radiusKM, count, staleTTL)
	}
	return nil, nil
}
func (r *stubRedisMatcher) MarkDriverClaimed(_ context.Context, id uuid.UUID) error {
	r.claimedIDs = append(r.claimedIDs, id)
	return nil
}
func (r *stubRedisMatcher) MarkDriverReleasedAvailable(_ context.Context, id uuid.UUID) error {
	r.releasedIDs = append(r.releasedIDs, id)
	return nil
}
func (r *stubRedisMatcher) MarkDriverTimedOutOffline(_ context.Context, id uuid.UUID) error {
	r.timedOutIDs = append(r.timedOutIDs, id)
	return nil
}

func TestService_CreateTrip_RadiusExpansionAndClaim(t *testing.T) {
	driverID := uuid.New()
	riderID := uuid.New()
	var seenRadii []float64

	redis := &stubRedisMatcher{
		findFn: func(_ context.Context, _, _, radiusKM float64, _ int, _ time.Duration) ([]location.Candidate, error) {
			seenRadii = append(seenRadii, radiusKM)
			if radiusKM == 5 {
				return nil, nil // empty at 5km -> should expand to 10km
			}
			return []location.Candidate{{DriverID: driverID, DistanceM: 6400}}, nil
		},
	}
	store := &stubTripStore{
		claimInitialFn: func(_ context.Context, tid, rid uuid.UUID, _ trip.CreateTripParams, _, _ string, cands []location.Candidate, _, _ time.Duration) (trip.Trip, bool, error) {
			return trip.Trip{ID: tid, RiderID: rid, DriverID: &cands[0].DriverID, Status: trip.StatusMatched}, true, nil
		},
	}

	svc := trip.NewService(store, redis, nil, trip.Config{MatchRadiusKM: 5, MatchRadiusExpandedKM: 10})
	out, err := svc.CreateTrip(context.Background(), riderID, "idem-1", "req-1", trip.CreateTripParams{PickupLat: 12.97, PickupLng: 77.59})
	if err != nil {
		t.Fatalf("CreateTrip error: %v", err)
	}
	if out.ResponseStatus != 201 || out.Trip.DriverID == nil || *out.Trip.DriverID != driverID {
		t.Fatalf("unexpected outcome: %+v", out)
	}
	if len(seenRadii) != 2 || seenRadii[0] != 5 || seenRadii[1] != 10 {
		t.Fatalf("expected radii [5 10], got %v", seenRadii)
	}
	if len(redis.claimedIDs) != 1 || redis.claimedIDs[0] != driverID {
		t.Fatalf("expected driver marked claimed in redis, got %v", redis.claimedIDs)
	}
}

func TestService_CreateTrip_ExpiredDuplicateMapsToIdempotencyReused(t *testing.T) {
	store := &stubTripStore{
		claimInitialFn: func(context.Context, uuid.UUID, uuid.UUID, trip.CreateTripParams, string, string, []location.Candidate, time.Duration, time.Duration) (trip.Trip, bool, error) {
			return trip.Trip{}, false, trip.ErrDuplicateIdempotency
		},
		lookupFn: func(context.Context, uuid.UUID, string) (trip.IdempotencyRecord, bool, error) {
			return trip.IdempotencyRecord{}, false, nil // expired/purged
		},
	}
	redis := &stubRedisMatcher{
		findFn: func(context.Context, float64, float64, float64, int, time.Duration) ([]location.Candidate, error) {
			return []location.Candidate{{DriverID: uuid.New(), DistanceM: 100}}, nil
		},
	}

	svc := trip.NewService(store, redis, nil, trip.Config{})
	_, err := svc.CreateTrip(context.Background(), uuid.New(), "old-key", "req-1", trip.CreateTripParams{PickupLat: 12.97, PickupLng: 77.59})
	if !errors.Is(err, trip.ErrIdempotencyKeyReused) {
		t.Fatalf("expected ErrIdempotencyKeyReused, got %v", err)
	}
}

func TestService_ReapExpiredOffers_RecoversStaleRequestedTrips(t *testing.T) {
	stuckTripID := uuid.New()
	timedOutTripID := uuid.New()
	newDriverID := uuid.New()

	var markedNoDriver []uuid.UUID
	store := &stubTripStore{
		listStaleReqFn: func(context.Context, time.Duration, int) ([]trip.Trip, error) {
			return []trip.Trip{
				{ID: stuckTripID, Status: trip.StatusRequested, MatchAttempts: 1, UpdatedAt: time.Now().Add(-15 * time.Second)},
				{ID: timedOutTripID, Status: trip.StatusRequested, MatchAttempts: 1, UpdatedAt: time.Now().Add(-2 * time.Minute)},
			}, nil
		},
		rematchClaimFn: func(_ context.Context, tid uuid.UUID, cands []location.Candidate, _ time.Duration) (trip.Trip, bool, error) {
			return trip.Trip{ID: tid, DriverID: &cands[0].DriverID, Status: trip.StatusMatched}, true, nil
		},
		markRematchNoneFn: func(_ context.Context, tid uuid.UUID, reason string) (trip.Trip, bool, error) {
			markedNoDriver = append(markedNoDriver, tid)
			return trip.Trip{ID: tid, Status: trip.StatusNoDriverFound}, true, nil
		},
	}

	callCount := 0
	redis := &stubRedisMatcher{
		findFn: func(context.Context, float64, float64, float64, int, time.Duration) ([]location.Candidate, error) {
			callCount++
			if callCount == 1 {
				return []location.Candidate{{DriverID: newDriverID, DistanceM: 250}}, nil
			}
			return nil, location.ErrRedisUnavailable
		},
	}

	svc := trip.NewService(store, redis, nil, trip.Config{OfferTTL: 30 * time.Second, MaxMatchAttempts: 3})
	reaped, err := svc.ReapExpiredOffers(context.Background())
	if err != nil {
		t.Fatalf("ReapExpiredOffers error: %v", err)
	}
	if reaped != 2 {
		t.Fatalf("expected 2 stale REQUESTED trips recovered, got %d", reaped)
	}
	if len(redis.claimedIDs) != 1 || redis.claimedIDs[0] != newDriverID {
		t.Fatalf("expected first stuck trip rematched to %s, got %v", newDriverID, redis.claimedIDs)
	}
	if len(markedNoDriver) != 1 || markedNoDriver[0] != timedOutTripID {
		t.Fatalf("expected second stuck trip marked NO_DRIVER_FOUND, got %v", markedNoDriver)
	}
}
