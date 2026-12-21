package httpapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/metrics"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
	"github.com/rsnishanth/routesync/internal/trip"
)

const maxIdempotencyKeyBytes = 128

// TripService abstracts trip matching and lifecycle operations for HTTP handlers and tests.
type TripService interface {
	CreateTrip(ctx context.Context, riderID uuid.UUID, idempotencyKey, requestID string, p trip.CreateTripParams) (trip.CreateTripOutcome, error)
	GetByID(ctx context.Context, tripID uuid.UUID) (trip.Trip, error)
	GetActiveForRider(ctx context.Context, riderID uuid.UUID) (trip.Trip, error)
	GetActiveForDriver(ctx context.Context, driverID uuid.UUID) (trip.Trip, error)
	AcceptOffer(ctx context.Context, tripID, driverID uuid.UUID) (trip.Trip, error)
	DeclineOffer(ctx context.Context, tripID, driverID uuid.UUID) (trip.Trip, error, error)
	StartTrip(ctx context.Context, tripID, driverID uuid.UUID) (trip.Trip, error)
	CompleteTrip(ctx context.Context, tripID, driverID uuid.UUID) (trip.Trip, error, error)
	CancelTrip(ctx context.Context, tripID, riderID uuid.UUID, reason string) (trip.Trip, error, error)
}

type tripHandler struct {
	logger   *slog.Logger
	svc      TripService
	metrics  *metrics.Metrics
	matchSem chan struct{}
}

func newTripHandler(logger *slog.Logger, svc TripService, maxInflight int, m *metrics.Metrics) *tripHandler {
	if maxInflight < 1 {
		maxInflight = 200
	}
	return &tripHandler{
		logger:   logger,
		svc:      svc,
		metrics:  m,
		matchSem: make(chan struct{}, maxInflight),
	}
}

type createTripRequest struct {
	PickupLat  *float64 `json:"pickup_lat"`
	PickupLng  *float64 `json:"pickup_lng"`
	DropoffLat *float64 `json:"dropoff_lat"`
	DropoffLng *float64 `json:"dropoff_lng"`
}

type cancelTripRequest struct {
	Reason string `json:"reason"`
}

func (h *tripHandler) createTrip(c *gin.Context) {
	start := time.Now()
	// Load shedding semaphore: non-blocking acquire returns 503 immediately when saturated.
	select {
	case h.matchSem <- struct{}{}:
		defer func() { <-h.matchSem }()
	default:
		h.metrics.IncClaimFailure("load_shed")
		h.metrics.ObserveMatch("rejected_inflight", time.Since(start))
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusServiceUnavailable, "LOAD_SHEDDED", "too many concurrent match requests; retry shortly")
		return
	}

	claims, ok := getClaims(c)
	if !ok {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing authentication claims")
		return
	}
	riderID, err := uuid.Parse(claims.Subject)
	if err != nil {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "token subject must be a valid UUID")
		return
	}

	idemKey := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
	if idemKey == "" {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "Idempotency-Key header is required")
		return
	}
	if len(idemKey) > maxIdempotencyKeyBytes {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "Idempotency-Key must be at most 128 bytes")
		return
	}

	var req createTripRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeError(c, http.StatusBadRequest, "INVALID_REQUEST", "invalid JSON request body")
		return
	}

	if req.PickupLat == nil || req.PickupLng == nil {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "pickup_lat and pickup_lng are required")
		return
	}
	if !validLat(*req.PickupLat) || !validLng(*req.PickupLng) {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "pickup coordinates out of range")
		return
	}
	if (req.DropoffLat == nil) != (req.DropoffLng == nil) {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "dropoff_lat and dropoff_lng must both be provided or both omitted")
		return
	}
	if req.DropoffLat != nil && (!validLat(*req.DropoffLat) || !validLng(*req.DropoffLng)) {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "dropoff coordinates out of range")
		return
	}

	outcome, err := h.svc.CreateTrip(c.Request.Context(), riderID, idemKey, getRequestID(c), trip.CreateTripParams{
		PickupLat:  *req.PickupLat,
		PickupLng:  *req.PickupLng,
		DropoffLat: req.DropoffLat,
		DropoffLng: req.DropoffLng,
	})
	if err != nil {
		switch {
		case errors.Is(err, trip.ErrIdempotencyKeyReused):
			h.metrics.IncIdempotencyReplay(http.StatusUnprocessableEntity)
			h.metrics.ObserveMatch("error", time.Since(start))
			writeError(c, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED", "Idempotency-Key was already used with a different request payload")
		case errors.Is(err, trip.ErrActiveTripExists):
			h.metrics.IncClaimFailure("active_rider_conflict")
			h.metrics.ObserveMatch("error", time.Since(start))
			writeError(c, http.StatusConflict, "ACTIVE_TRIP_EXISTS", "rider already has an active trip")
		case errors.Is(err, trip.ErrNoDriverFound):
			h.metrics.ObserveMatch("no_driver", time.Since(start))
			c.Data(outcome.ResponseStatus, "application/json; charset=utf-8", outcome.ResponseBody)
		case errors.Is(err, location.ErrEpochRebuilding):
			h.metrics.IncClaimFailure("epoch_rebuilding")
			h.metrics.ObserveMatch("error", time.Since(start))
			c.Writer.Header().Set("Retry-After", "1")
			writeError(c, http.StatusServiceUnavailable, "EPOCH_REBUILDING", "spatial index is rebuilding; retry shortly")
		case errors.Is(err, postgres.ErrPoolAcquireTimeout):
			h.metrics.IncClaimFailure("pool_timeout")
			h.metrics.ObserveMatch("error", time.Since(start))
			writePoolTimeoutError(c)
		case errors.Is(err, location.ErrRedisUnavailable):
			h.logger.Error("create trip redis failed", "request_id", getRequestID(c), "rider_id", riderID.String(), "error", err)
			h.metrics.IncClaimFailure("redis_error")
			h.metrics.ObserveMatch("error", time.Since(start))
			c.Writer.Header().Set("Retry-After", "1")
			writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "spatial index temporarily unavailable")
		default:
			h.logger.Error("create trip failed", "request_id", getRequestID(c), "rider_id", riderID.String(), "error", err)
			h.metrics.IncClaimFailure("error")
			h.metrics.ObserveMatch("error", time.Since(start))
			writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to create trip")
		}
		return
	}

	if outcome.Replayed {
		h.metrics.IncIdempotencyReplay(outcome.ResponseStatus)
		result := "matched"
		if outcome.ResponseStatus == http.StatusConflict {
			result = "no_driver"
		}
		h.metrics.ObserveMatch(result, time.Since(start))
		c.Writer.Header().Set("Idempotency-Replayed", "true")
		c.Data(outcome.ResponseStatus, "application/json; charset=utf-8", outcome.ResponseBody)
		return
	}

	if outcome.RedisSyncErr != nil {
		h.metrics.IncClaimFailure("redis_error")
		h.metrics.ObserveMatch("matched", time.Since(start))
		h.logger.Error("trip claim redis sync failed",
			"request_id", getRequestID(c),
			"trip_id", outcome.Trip.ID.String(),
			"error", outcome.RedisSyncErr,
		)
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "trip matched; failed to sync cache, retry safely")
		return
	}

	h.metrics.ObserveMatch("matched", time.Since(start))
	c.JSON(http.StatusCreated, outcome.Trip)
}

func (h *tripHandler) getTrip(c *gin.Context) {
	id, ok := parseTripIDParam(c)
	if !ok {
		return
	}
	claims, ok := getClaims(c)
	if !ok {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing authentication claims")
		return
	}

	t, err := h.svc.GetByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, trip.ErrNotFound) {
			writeError(c, http.StatusNotFound, "TRIP_NOT_FOUND", "trip not found")
			return
		}
		if errors.Is(err, postgres.ErrPoolAcquireTimeout) {
			writePoolTimeoutError(c)
			return
		}
		h.logger.Error("get trip failed", "request_id", getRequestID(c), "trip_id", id.String(), "error", err)
		writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to fetch trip")
		return
	}

	if !canReadTrip(claims, t) {
		writeError(c, http.StatusForbidden, "FORBIDDEN", "insufficient permissions for trip resource")
		return
	}

	c.JSON(http.StatusOK, t)
}

func (h *tripHandler) getActiveTrip(c *gin.Context) {
	claims, ok := getClaims(c)
	if !ok {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing authentication claims")
		return
	}
	userID, err := uuid.Parse(claims.Subject)
	if err != nil {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "token subject must be a valid UUID")
		return
	}

	var t trip.Trip
	switch claims.Role {
	case auth.RoleRider:
		t, err = h.svc.GetActiveForRider(c.Request.Context(), userID)
	case auth.RoleDriver:
		t, err = h.svc.GetActiveForDriver(c.Request.Context(), userID)
	default:
		writeError(c, http.StatusForbidden, "FORBIDDEN", "only riders and drivers can query active trips")
		return
	}

	if err != nil {
		if errors.Is(err, trip.ErrNotFound) {
			writeError(c, http.StatusNotFound, "TRIP_NOT_FOUND", "no active trip found")
			return
		}
		if errors.Is(err, postgres.ErrPoolAcquireTimeout) {
			writePoolTimeoutError(c)
			return
		}
		h.logger.Error("get active trip failed", "request_id", getRequestID(c), "user_id", userID.String(), "error", err)
		writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to fetch active trip")
		return
	}

	c.JSON(http.StatusOK, t)
}

func (h *tripHandler) acceptOffer(c *gin.Context) {
	tripID, driverID, ok := parseTripAndActor(c)
	if !ok {
		return
	}
	t, err := h.svc.AcceptOffer(c.Request.Context(), tripID, driverID)
	if err != nil {
		h.writeTransitionError(c, tripID, "accept offer", err)
		return
	}
	h.metrics.IncOfferOutcome("accepted")
	c.JSON(http.StatusOK, t)
}

func (h *tripHandler) declineOffer(c *gin.Context) {
	tripID, driverID, ok := parseTripAndActor(c)
	if !ok {
		return
	}
	t, err, redisErr := h.svc.DeclineOffer(c.Request.Context(), tripID, driverID)
	if err != nil {
		h.writeTransitionError(c, tripID, "decline offer", err)
		return
	}
	h.metrics.IncOfferOutcome("declined")
	if redisErr != nil {
		h.logger.Error("decline offer redis sync failed", "request_id", getRequestID(c), "trip_id", tripID.String(), "error", redisErr)
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "offer declined; failed to sync cache, retry safely")
		return
	}
	c.JSON(http.StatusOK, t)
}

func (h *tripHandler) startTrip(c *gin.Context) {
	tripID, driverID, ok := parseTripAndActor(c)
	if !ok {
		return
	}
	t, err := h.svc.StartTrip(c.Request.Context(), tripID, driverID)
	if err != nil {
		h.writeTransitionError(c, tripID, "start trip", err)
		return
	}
	c.JSON(http.StatusOK, t)
}

func (h *tripHandler) completeTrip(c *gin.Context) {
	tripID, driverID, ok := parseTripAndActor(c)
	if !ok {
		return
	}
	t, err, redisErr := h.svc.CompleteTrip(c.Request.Context(), tripID, driverID)
	if err != nil {
		h.writeTransitionError(c, tripID, "complete trip", err)
		return
	}
	if redisErr != nil {
		h.logger.Error("complete trip redis sync failed", "request_id", getRequestID(c), "trip_id", tripID.String(), "error", redisErr)
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "trip completed; failed to sync cache, retry safely")
		return
	}
	c.JSON(http.StatusOK, t)
}

func (h *tripHandler) cancelTrip(c *gin.Context) {
	tripID, riderID, ok := parseTripAndActor(c)
	if !ok {
		return
	}

	var req cancelTripRequest
	if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
		writeError(c, http.StatusBadRequest, "INVALID_REQUEST", "invalid JSON request body")
		return
	}

	reason := strings.TrimSpace(req.Reason)
	if len(reason) > 256 {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "cancel reason must be at most 256 bytes")
		return
	}

	t, err, redisErr := h.svc.CancelTrip(c.Request.Context(), tripID, riderID, reason)
	if err != nil {
		h.writeTransitionError(c, tripID, "cancel trip", err)
		return
	}
	if t.DriverID != nil {
		h.metrics.IncOfferOutcome("cancelled")
	}
	if redisErr != nil {
		h.logger.Error("cancel trip redis sync failed", "request_id", getRequestID(c), "trip_id", tripID.String(), "error", redisErr)
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "trip cancelled; failed to sync cache, retry safely")
		return
	}
	c.JSON(http.StatusOK, t)
}

func (h *tripHandler) writeTransitionError(c *gin.Context, tripID uuid.UUID, op string, err error) {
	switch {
	case errors.Is(err, trip.ErrNotFound):
		writeError(c, http.StatusNotFound, "TRIP_NOT_FOUND", "trip not found")
	case errors.Is(err, trip.ErrForbidden):
		writeError(c, http.StatusForbidden, "FORBIDDEN", "not authorized for this trip")
	case errors.Is(err, trip.ErrOfferExpired):
		writeError(c, http.StatusConflict, "OFFER_EXPIRED", "trip offer has expired")
	case errors.Is(err, trip.ErrInvalidTripState):
		writeError(c, http.StatusConflict, "INVALID_TRIP_STATE", "trip state does not allow this transition")
	case errors.Is(err, postgres.ErrPoolAcquireTimeout):
		writePoolTimeoutError(c)
	default:
		h.logger.Error(op+" failed", "request_id", getRequestID(c), "trip_id", tripID.String(), "error", err)
		writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to "+op)
	}
}

func parseTripIDParam(c *gin.Context) (uuid.UUID, bool) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		writeError(c, http.StatusBadRequest, "INVALID_TRIP_ID", "trip id must be a valid UUID")
		return uuid.Nil, false
	}
	return id, true
}

func parseTripAndActor(c *gin.Context) (uuid.UUID, uuid.UUID, bool) {
	tripID, ok := parseTripIDParam(c)
	if !ok {
		return uuid.Nil, uuid.Nil, false
	}
	claims, ok := getClaims(c)
	if !ok {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing authentication claims")
		return uuid.Nil, uuid.Nil, false
	}
	actorID, err := uuid.Parse(claims.Subject)
	if err != nil {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "token subject must be a valid UUID")
		return uuid.Nil, uuid.Nil, false
	}
	return tripID, actorID, true
}

func canReadTrip(claims auth.Claims, t trip.Trip) bool {
	switch claims.Role {
	case auth.RoleAdmin:
		return true
	case auth.RoleRider:
		return claims.Subject == t.RiderID.String()
	case auth.RoleDriver:
		return t.DriverID != nil && claims.Subject == t.DriverID.String()
	default:
		return false
	}
}

func validLat(lat float64) bool {
	return !math.IsNaN(lat) && !math.IsInf(lat, 0) && lat >= -90 && lat <= 90
}

func validLng(lng float64) bool {
	return !math.IsNaN(lng) && !math.IsInf(lng, 0) && lng >= -180 && lng <= 180
}
