package trip

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/metrics"
)

const (
	defaultReaperBatchSize   = 100
	defaultReaperTickTimeout = 5 * time.Second
	defaultStaleRequestedAge = 10 * time.Second
	defaultCleanupBatchSize  = 1000
	defaultCleanupInterval   = 1 * time.Hour
)

// Store defines the PostgreSQL operations used by Service.
type Store interface {
	LookupIdempotency(ctx context.Context, riderID uuid.UUID, idempotencyKey string) (IdempotencyRecord, bool, error)
	ClaimInitialTrip(ctx context.Context, tripID, riderID uuid.UUID, p CreateTripParams, idempotencyKey, requestHash string, candidates []location.Candidate, offerTTL, idempotencyTTL time.Duration) (Trip, bool, error)
	RecordNoDriverFound(ctx context.Context, tripID, riderID uuid.UUID, p CreateTripParams, idempotencyKey, requestHash string, responseBody json.RawMessage, idempotencyTTL time.Duration) error
	RematchClaim(ctx context.Context, tripID uuid.UUID, candidates []location.Candidate, offerTTL time.Duration) (Trip, bool, error)
	MarkRematchNoDriverFound(ctx context.Context, tripID uuid.UUID, reason string) (Trip, bool, error)
	GetByID(ctx context.Context, id uuid.UUID) (Trip, error)
	GetActiveForRider(ctx context.Context, riderID uuid.UUID) (Trip, error)
	GetActiveForDriver(ctx context.Context, driverID uuid.UUID) (Trip, error)
	AcceptOffer(ctx context.Context, tripID, driverID uuid.UUID) (Trip, error)
	DeclineOffer(ctx context.Context, tripID, driverID uuid.UUID) (TransitionResult, error)
	StartTrip(ctx context.Context, tripID, driverID uuid.UUID) (Trip, error)
	CompleteTrip(ctx context.Context, tripID, driverID uuid.UUID) (TransitionResult, error)
	CancelTrip(ctx context.Context, tripID, riderID uuid.UUID, reason string) (TransitionResult, error)
	ListExpiredOfferIDs(ctx context.Context, limit int) ([]uuid.UUID, error)
	ListStaleRequestedTrips(ctx context.Context, staleAfter time.Duration, limit int) ([]Trip, error)
	ExpireOffer(ctx context.Context, tripID uuid.UUID) (TransitionResult, bool, error)
	CleanupExpiredIdempotencyKeys(ctx context.Context, limit int) (int64, error)
}

// RedisMatcher defines the Redis operations used by Service.
type RedisMatcher interface {
	FindCandidates(ctx context.Context, lat, lng, radiusKM float64, count int, staleTTL time.Duration) ([]location.Candidate, error)
	MarkDriverClaimed(ctx context.Context, driverID uuid.UUID) error
	MarkDriverReleasedAvailable(ctx context.Context, driverID uuid.UUID) error
	MarkDriverTimedOutOffline(ctx context.Context, driverID uuid.UUID) error
}

// Config configures matching radii, offer timing, and idempotency retention.
type Config struct {
	MatchRadiusKM         float64
	MatchRadiusExpandedKM float64
	MatchCandidateCount   int
	StaleDriverTTL        time.Duration
	OfferTTL              time.Duration
	MaxMatchAttempts      int
	OfferReaperInterval   time.Duration
	IdempotencyTTL        time.Duration
}

// CreateTripOutcome carries either a matched trip or a replayed idempotent response.
type CreateTripOutcome struct {
	Replayed       bool
	ResponseStatus int
	ResponseBody   json.RawMessage
	Trip           Trip
	RedisSyncErr   error
}

// Service coordinates matching, trip transitions, offer timeout reaping, and idempotency cleanup.
type Service struct {
	store   Store
	redis   RedisMatcher
	logger  *slog.Logger
	metrics *metrics.Metrics
	cfg     Config
}

// SetMetrics attaches Prometheus metrics to the trip service.
func (s *Service) SetMetrics(m *metrics.Metrics) {
	s.metrics = m
}

// NewService constructs a trip Service.
func NewService(store Store, redis RedisMatcher, logger *slog.Logger, cfg Config) *Service {
	if cfg.MatchRadiusKM <= 0 {
		cfg.MatchRadiusKM = 5
	}
	if cfg.MatchRadiusExpandedKM <= 0 {
		cfg.MatchRadiusExpandedKM = 10
	}
	if cfg.MatchCandidateCount <= 0 {
		cfg.MatchCandidateCount = 25
	}
	if cfg.StaleDriverTTL <= 0 {
		cfg.StaleDriverTTL = 30 * time.Second
	}
	if cfg.OfferTTL <= 0 {
		cfg.OfferTTL = 30 * time.Second
	}
	if cfg.MaxMatchAttempts <= 0 {
		cfg.MaxMatchAttempts = 3
	}
	if cfg.OfferReaperInterval <= 0 {
		cfg.OfferReaperInterval = 5 * time.Second
	}
	if cfg.IdempotencyTTL <= 0 {
		cfg.IdempotencyTTL = 24 * time.Hour
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		store:  store,
		redis:  redis,
		logger: logger,
		cfg:    cfg,
	}
}

// HashTripRequest returns a deterministic SHA-256 hex digest of canonical trip coordinates.
func HashTripRequest(p CreateTripParams) string {
	canonical := struct {
		PickupLat  float64  `json:"pickup_lat"`
		PickupLng  float64  `json:"pickup_lng"`
		DropoffLat *float64 `json:"dropoff_lat"`
		DropoffLng *float64 `json:"dropoff_lng"`
	}{
		PickupLat:  p.PickupLat,
		PickupLng:  p.PickupLng,
		DropoffLat: p.DropoffLat,
		DropoffLng: p.DropoffLng,
	}
	b, _ := json.Marshal(canonical)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// CreateTrip performs idempotency check, 5km->10km candidate discovery, atomic SKIP LOCKED claim,
// and post-commit Redis sync.
func (s *Service) CreateTrip(ctx context.Context, riderID uuid.UUID, idempotencyKey, requestID string, p CreateTripParams) (CreateTripOutcome, error) {
	reqHash := HashTripRequest(p)

	if rec, found, err := s.store.LookupIdempotency(ctx, riderID, idempotencyKey); err != nil {
		return CreateTripOutcome{}, err
	} else if found {
		if rec.RequestHash != reqHash {
			return CreateTripOutcome{}, ErrIdempotencyKeyReused
		}
		return CreateTripOutcome{
			Replayed:       true,
			ResponseStatus: rec.ResponseStatus,
			ResponseBody:   rec.ResponseBody,
		}, nil
	}

	tripID := uuid.New()
	radii := []float64{s.cfg.MatchRadiusKM}
	if s.cfg.MatchRadiusExpandedKM > s.cfg.MatchRadiusKM {
		radii = append(radii, s.cfg.MatchRadiusExpandedKM)
	}

	for _, radiusKM := range radii {
		candidates, err := s.redis.FindCandidates(ctx, p.PickupLat, p.PickupLng, radiusKM, s.cfg.MatchCandidateCount, s.cfg.StaleDriverTTL)
		if err != nil {
			return CreateTripOutcome{}, err
		}
		if len(candidates) == 0 {
			continue
		}

		t, claimed, err := s.store.ClaimInitialTrip(ctx, tripID, riderID, p, idempotencyKey, reqHash, candidates, s.cfg.OfferTTL, s.cfg.IdempotencyTTL)
		if err != nil {
			if errors.Is(err, ErrDuplicateIdempotency) {
				return s.replayAfterDuplicate(ctx, riderID, idempotencyKey, reqHash)
			}
			if errors.Is(err, ErrClaimConflict) {
				s.metrics.IncClaimFailure("invariant_violation")
				s.logger.Error("match claim invariant conflict", "rider_id", riderID.String(), "trip_id", tripID.String(), "error", err)
				continue
			}
			return CreateTripOutcome{}, err
		}
		if !claimed {
			s.metrics.IncClaimFailure("all_busy_or_locked")
		}
		if claimed {
			var syncErr error
			if t.DriverID != nil {
				syncErr = s.redis.MarkDriverClaimed(ctx, *t.DriverID)
			}
			return CreateTripOutcome{
				ResponseStatus: 201,
				Trip:           t,
				RedisSyncErr:   syncErr,
			}, nil
		}
	}

	noDriverBody, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"code":       "NO_DRIVER_FOUND",
			"message":    "no available driver found nearby",
			"request_id": requestID,
		},
	})
	if err := s.store.RecordNoDriverFound(ctx, tripID, riderID, p, idempotencyKey, reqHash, noDriverBody, s.cfg.IdempotencyTTL); err != nil {
		if errors.Is(err, ErrDuplicateIdempotency) {
			return s.replayAfterDuplicate(ctx, riderID, idempotencyKey, reqHash)
		}
		return CreateTripOutcome{}, err
	}
	return CreateTripOutcome{
		ResponseStatus: 409,
		ResponseBody:   noDriverBody,
	}, ErrNoDriverFound
}

func (s *Service) replayAfterDuplicate(ctx context.Context, riderID uuid.UUID, idempotencyKey, reqHash string) (CreateTripOutcome, error) {
	rec, found, err := s.store.LookupIdempotency(ctx, riderID, idempotencyKey)
	if err != nil {
		return CreateTripOutcome{}, err
	}
	if !found {
		return CreateTripOutcome{}, ErrIdempotencyKeyReused
	}
	if rec.RequestHash != reqHash {
		return CreateTripOutcome{}, ErrIdempotencyKeyReused
	}
	return CreateTripOutcome{
		Replayed:       true,
		ResponseStatus: rec.ResponseStatus,
		ResponseBody:   rec.ResponseBody,
	}, nil
}

// GetByID returns a trip by ID.
func (s *Service) GetByID(ctx context.Context, tripID uuid.UUID) (Trip, error) {
	return s.store.GetByID(ctx, tripID)
}

// GetActiveForRider returns the rider's active trip.
func (s *Service) GetActiveForRider(ctx context.Context, riderID uuid.UUID) (Trip, error) {
	return s.store.GetActiveForRider(ctx, riderID)
}

// GetActiveForDriver returns the driver's active trip.
func (s *Service) GetActiveForDriver(ctx context.Context, driverID uuid.UUID) (Trip, error) {
	return s.store.GetActiveForDriver(ctx, driverID)
}

// AcceptOffer transitions MATCHED -> ACCEPTED.
func (s *Service) AcceptOffer(ctx context.Context, tripID, driverID uuid.UUID) (Trip, error) {
	return s.store.AcceptOffer(ctx, tripID, driverID)
}

// DeclineOffer releases the driver (PG then Redis), then immediately attempts to re-match the trip.
// Returns redisSyncErr != nil if post-commit Redis sync failed (PG change remains committed).
func (s *Service) DeclineOffer(ctx context.Context, tripID, driverID uuid.UUID) (Trip, error, error) {
	res, err := s.store.DeclineOffer(ctx, tripID, driverID)
	if err != nil {
		return Trip{}, err, nil
	}

	if res.ReleasedDriverID != nil {
		if syncErr := s.redis.MarkDriverReleasedAvailable(ctx, *res.ReleasedDriverID); syncErr != nil {
			return res.Trip, nil, syncErr
		}
	}

	updated, rematchErr, rematchRedisErr := s.rematchTrip(ctx, res.Trip)
	if rematchErr != nil {
		s.logger.Warn("rematch after decline failed", "trip_id", tripID.String(), "error", rematchErr)
		return res.Trip, nil, nil
	}
	return updated, nil, rematchRedisErr
}

// StartTrip transitions ACCEPTED -> IN_PROGRESS.
func (s *Service) StartTrip(ctx context.Context, tripID, driverID uuid.UUID) (Trip, error) {
	return s.store.StartTrip(ctx, tripID, driverID)
}

// CompleteTrip transitions IN_PROGRESS -> COMPLETED, releases driver in PG, then syncs Redis.
func (s *Service) CompleteTrip(ctx context.Context, tripID, driverID uuid.UUID) (Trip, error, error) {
	res, err := s.store.CompleteTrip(ctx, tripID, driverID)
	if err != nil {
		return Trip{}, err, nil
	}
	var syncErr error
	if res.ReleasedDriverID != nil {
		syncErr = s.redis.MarkDriverReleasedAvailable(ctx, *res.ReleasedDriverID)
	}
	return res.Trip, nil, syncErr
}

// CancelTrip cancels a REQUESTED or MATCHED trip as the owning rider and releases any assigned driver.
func (s *Service) CancelTrip(ctx context.Context, tripID, riderID uuid.UUID, reason string) (Trip, error, error) {
	res, err := s.store.CancelTrip(ctx, tripID, riderID, reason)
	if err != nil {
		return Trip{}, err, nil
	}
	var syncErr error
	if res.ReleasedDriverID != nil {
		syncErr = s.redis.MarkDriverReleasedAvailable(ctx, *res.ReleasedDriverID)
	}
	return res.Trip, nil, syncErr
}

func (s *Service) rematchTrip(ctx context.Context, t Trip) (Trip, error, error) {
	if int(t.MatchAttempts) >= s.cfg.MaxMatchAttempts {
		updated, ok, err := s.store.MarkRematchNoDriverFound(ctx, t.ID, "max_match_attempts")
		if err != nil {
			return t, err, nil
		}
		if ok {
			return updated, nil, nil
		}
		return t, nil, nil
	}

	excluded := make(map[uuid.UUID]struct{}, len(t.ExcludedDriverIDs))
	for _, id := range t.ExcludedDriverIDs {
		excluded[id] = struct{}{}
	}

	radii := []float64{s.cfg.MatchRadiusKM}
	if s.cfg.MatchRadiusExpandedKM > s.cfg.MatchRadiusKM {
		radii = append(radii, s.cfg.MatchRadiusExpandedKM)
	}

	for _, radiusKM := range radii {
		candidates, err := s.redis.FindCandidates(ctx, t.PickupLat, t.PickupLng, radiusKM, s.cfg.MatchCandidateCount, s.cfg.StaleDriverTTL)
		if err != nil {
			return t, err, nil
		}
		filtered := make([]location.Candidate, 0, len(candidates))
		for _, c := range candidates {
			if _, skip := excluded[c.DriverID]; skip {
				continue
			}
			filtered = append(filtered, c)
		}
		if len(filtered) == 0 {
			continue
		}

		updated, claimed, err := s.store.RematchClaim(ctx, t.ID, filtered, s.cfg.OfferTTL)
		if err != nil {
			if errors.Is(err, ErrClaimConflict) {
				s.logger.Error("rematch claim invariant conflict", "trip_id", t.ID.String(), "error", err)
				continue
			}
			return t, err, nil
		}
		if claimed {
			var syncErr error
			if updated.DriverID != nil {
				syncErr = s.redis.MarkDriverClaimed(ctx, *updated.DriverID)
			}
			return updated, nil, syncErr
		}
	}

	updated, ok, err := s.store.MarkRematchNoDriverFound(ctx, t.ID, "no_driver_found")
	if err != nil {
		return t, err, nil
	}
	if ok {
		return updated, nil, nil
	}
	return t, nil, nil
}

// ReapExpiredOffers executes one sweep of expired MATCHED offers.
func (s *Service) ReapExpiredOffers(ctx context.Context) (int, error) {
	if s.metrics != nil {
		if counter, ok := s.store.(interface {
			CountPendingOffers(context.Context) (int, error)
		}); ok {
			if pending, cerr := counter.CountPendingOffers(ctx); cerr == nil {
				s.metrics.SetOffersPending(pending)
			}
		}
	}
	ids, err := s.store.ListExpiredOfferIDs(ctx, defaultReaperBatchSize)
	if err != nil {
		return 0, err
	}

	reaped := 0
	for _, id := range ids {
		res, expired, err := s.store.ExpireOffer(ctx, id)
		if err != nil {
			s.logger.Warn("expire offer failed", "trip_id", id.String(), "error", err)
			continue
		}
		if !expired {
			continue
		}
		reaped++
		s.metrics.IncOfferOutcome("timeout")

		if res.ReleasedDriverID != nil {
			if syncErr := s.redis.MarkDriverTimedOutOffline(ctx, *res.ReleasedDriverID); syncErr != nil {
				s.logger.Warn("failed to sync timed out driver offline in redis",
					"trip_id", id.String(),
					"driver_id", res.ReleasedDriverID.String(),
					"error", syncErr,
				)
			}
		}

		updated, rematchErr, rematchRedisErr := s.rematchTrip(ctx, res.Trip)
		if rematchErr != nil {
			s.logger.Warn("rematch after offer timeout failed", "trip_id", id.String(), "error", rematchErr)
			continue
		}
		if rematchRedisErr != nil {
			s.logger.Warn("failed to sync rematched driver in redis after timeout", "trip_id", updated.ID.String(), "error", rematchRedisErr)
		}
	}
	staleTrips, staleErr := s.store.ListStaleRequestedTrips(ctx, defaultStaleRequestedAge, defaultReaperBatchSize)
	if staleErr != nil {
		s.logger.Warn("list stale requested trips failed", "error", staleErr)
	} else {
		for _, t := range staleTrips {
			updated, rematchErr, rematchRedisErr := s.rematchTrip(ctx, t)
			if rematchErr != nil {
				// If a trip has been stuck in REQUESTED longer than 2x OfferTTL (e.g. prolonged Redis outage),
				// fail it cleanly to NO_DRIVER_FOUND so the rider is not permanently blocked.
				if time.Since(t.UpdatedAt) > 2*s.cfg.OfferTTL {
					if _, ok, markErr := s.store.MarkRematchNoDriverFound(ctx, t.ID, "rematch_timeout"); markErr != nil {
						s.logger.Warn("mark stale requested trip NO_DRIVER_FOUND failed", "trip_id", t.ID.String(), "error", markErr)
					} else if ok {
						reaped++
					}
				} else {
					s.logger.Warn("rematch stale requested trip failed", "trip_id", t.ID.String(), "error", rematchErr)
				}
				continue
			}
			reaped++
			if rematchRedisErr != nil {
				s.logger.Warn("failed to sync rematched driver in redis for stale requested trip", "trip_id", updated.ID.String(), "error", rematchRedisErr)
			}
		}
	}

	if reaped > 0 && s.metrics != nil {
		if counter, ok := s.store.(interface {
			CountPendingOffers(context.Context) (int, error)
		}); ok {
			if pending, cerr := counter.CountPendingOffers(ctx); cerr == nil {
				s.metrics.SetOffersPending(pending)
			}
		}
	}
	return reaped, nil
}

// RunReaper ticks every OfferReaperInterval until ctx is cancelled.
func (s *Service) RunReaper(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.OfferReaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tickCtx, cancel := context.WithTimeout(ctx, defaultReaperTickTimeout)
			reaped, err := s.ReapExpiredOffers(tickCtx)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				s.logger.Warn("offer reaper tick failed", "error", err)
				continue
			}
			if reaped > 0 {
				s.logger.Info("offer reaper tick completed", "reaped", reaped)
			}
		}
	}
}

// RunIdempotencyCleanup deletes expired idempotency_keys rows hourly until ctx is cancelled.
func (s *Service) RunIdempotencyCleanup(ctx context.Context) {
	ticker := time.NewTicker(defaultCleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tickCtx, cancel := context.WithTimeout(ctx, defaultReaperTickTimeout)
			deleted, err := s.store.CleanupExpiredIdempotencyKeys(tickCtx, defaultCleanupBatchSize)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				s.logger.Warn("idempotency cleanup failed", "error", err)
				continue
			}
			if deleted > 0 {
				s.logger.Info("idempotency cleanup completed", "deleted", deleted)
			}
		}
	}
}
