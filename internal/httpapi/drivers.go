package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
)

// DriverStore abstracts driver persistence for handlers and tests.
type DriverStore interface {
	Create(ctx context.Context, p driver.CreateParams) (driver.Driver, error)
	GetByID(ctx context.Context, id uuid.UUID) (driver.Driver, error)
	SetAvailability(ctx context.Context, id uuid.UUID, status driver.AvailabilityStatus) (driver.Driver, error)
}

// AvailabilitySyncer synchronizes committed driver availability changes to Redis.
type AvailabilitySyncer interface {
	SyncAvailability(ctx context.Context, driverID uuid.UUID, status driver.AvailabilityStatus) error
}

type driverHandler struct {
	logger    *slog.Logger
	store     DriverStore
	availSync AvailabilitySyncer
}

type createDriverRequest struct {
	FullName     string `json:"full_name"`
	VehiclePlate string `json:"vehicle_plate"`
}

type setAvailabilityRequest struct {
	Status string `json:"status"`
}

func (h *driverHandler) createDriver(c *gin.Context) {
	var req createDriverRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeError(c, http.StatusBadRequest, "INVALID_REQUEST", "invalid JSON request body")
		return
	}

	req.FullName = strings.TrimSpace(req.FullName)
	req.VehiclePlate = strings.TrimSpace(req.VehiclePlate)
	if req.FullName == "" || req.VehiclePlate == "" {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "full_name and vehicle_plate are required")
		return
	}
	if len(req.FullName) > 120 || len(req.VehiclePlate) > 32 {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "full_name (max 120) or vehicle_plate (max 32) exceeds length limit")
		return
	}

	d, err := h.store.Create(c.Request.Context(), driver.CreateParams{
		FullName:     req.FullName,
		VehiclePlate: req.VehiclePlate,
	})
	if err != nil {
		if errors.Is(err, driver.ErrAlreadyExists) {
			writeError(c, http.StatusConflict, "VEHICLE_PLATE_EXISTS", "a driver with that vehicle plate already exists")
			return
		}
		if errors.Is(err, postgres.ErrPoolAcquireTimeout) {
			writePoolTimeoutError(c)
			return
		}
		h.logger.Error("create driver failed", "request_id", getRequestID(c), "error", err)
		writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to create driver")
		return
	}

	c.JSON(http.StatusCreated, d)
}

func (h *driverHandler) getDriver(c *gin.Context) {
	id, ok := parseDriverIDParam(c)
	if !ok {
		return
	}
	if !authorizeDriverAccess(c, id) {
		return
	}

	d, err := h.store.GetByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, driver.ErrNotFound) {
			writeError(c, http.StatusNotFound, "DRIVER_NOT_FOUND", "driver not found")
			return
		}
		if errors.Is(err, postgres.ErrPoolAcquireTimeout) {
			writePoolTimeoutError(c)
			return
		}
		h.logger.Error("get driver failed", "request_id", getRequestID(c), "driver_id", id.String(), "error", err)
		writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to fetch driver")
		return
	}

	c.JSON(http.StatusOK, d)
}

func (h *driverHandler) setAvailability(c *gin.Context) {
	id, ok := parseDriverIDParam(c)
	if !ok {
		return
	}
	if !authorizeDriverAccess(c, id) {
		return
	}

	var req setAvailabilityRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeError(c, http.StatusBadRequest, "INVALID_REQUEST", "invalid JSON request body")
		return
	}

	status := driver.AvailabilityStatus(req.Status)
	if status != driver.StatusAvailable && status != driver.StatusOffline {
		writeError(c, http.StatusBadRequest, "INVALID_STATUS", "status must be AVAILABLE or OFFLINE")
		return
	}

	d, err := h.store.SetAvailability(c.Request.Context(), id, status)
	if err != nil {
		switch {
		case errors.Is(err, driver.ErrNotFound):
			writeError(c, http.StatusNotFound, "DRIVER_NOT_FOUND", "driver not found")
		case errors.Is(err, driver.ErrInvalidTransition):
			writeError(c, http.StatusConflict, "DRIVER_ON_TRIP", "cannot change availability while driver is ON_TRIP")
		case errors.Is(err, driver.ErrInvalidStatus):
			writeError(c, http.StatusBadRequest, "INVALID_STATUS", "status must be AVAILABLE or OFFLINE")
		case errors.Is(err, postgres.ErrPoolAcquireTimeout):
			writePoolTimeoutError(c)
		default:
			h.logger.Error("set availability failed", "request_id", getRequestID(c), "driver_id", id.String(), "error", err)
			writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to update driver availability")
		}
		return
	}

	if h.availSync != nil {
		if syncErr := h.availSync.SyncAvailability(c.Request.Context(), d.ID, d.AvailabilityStatus); syncErr != nil {
			h.logger.Error("availability redis sync failed",
				"request_id", getRequestID(c),
				"driver_id", id.String(),
				"status", string(d.AvailabilityStatus),
				"error", syncErr,
			)
			c.Writer.Header().Set("Retry-After", "1")
			writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "availability saved; failed to sync cache, retry safely")
			return
		}
	}

	c.JSON(http.StatusOK, d)
}

func parseDriverIDParam(c *gin.Context) (uuid.UUID, bool) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		writeError(c, http.StatusBadRequest, "INVALID_DRIVER_ID", "driver id must be a valid UUID")
		return uuid.Nil, false
	}
	return id, true
}

func authorizeDriverAccess(c *gin.Context, targetID uuid.UUID) bool {
	claims, ok := getClaims(c)
	if !ok {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing authentication claims")
		return false
	}
	if claims.Role == auth.RoleAdmin {
		return true
	}
	if claims.Role == auth.RoleDriver && claims.Subject == targetID.String() {
		return true
	}
	writeError(c, http.StatusForbidden, "FORBIDDEN", "insufficient permissions for driver resource")
	return false
}
