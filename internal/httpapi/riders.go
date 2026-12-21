package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/mail"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
	"github.com/rsnishanth/routesync/internal/rider"
)

// RiderStore abstracts rider persistence for handlers and tests.
type RiderStore interface {
	Create(ctx context.Context, p rider.CreateParams) (rider.Rider, error)
	GetByID(ctx context.Context, id uuid.UUID) (rider.Rider, error)
}

type riderHandler struct {
	logger *slog.Logger
	store  RiderStore
}

type createRiderRequest struct {
	FullName string `json:"full_name"`
	Email    string `json:"email"`
}

func (h *riderHandler) createRider(c *gin.Context) {
	var req createRiderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeError(c, http.StatusBadRequest, "INVALID_REQUEST", "invalid JSON request body")
		return
	}

	req.FullName = strings.TrimSpace(req.FullName)
	req.Email = strings.ToLower(strings.TrimSpace(req.Email))
	if req.FullName == "" || req.Email == "" {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "full_name and email are required")
		return
	}
	if len(req.FullName) > 120 || len(req.Email) > 254 {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "full_name (max 120) or email (max 254) exceeds length limit")
		return
	}
	addr, err := mail.ParseAddress(req.Email)
	if err != nil || addr.Address != req.Email {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "email must be a valid email address")
		return
	}

	r, err := h.store.Create(c.Request.Context(), rider.CreateParams{
		FullName: req.FullName,
		Email:    req.Email,
	})
	if err != nil {
		if errors.Is(err, rider.ErrAlreadyExists) {
			writeError(c, http.StatusConflict, "RIDER_EMAIL_EXISTS", "a rider with that email already exists")
			return
		}
		if errors.Is(err, postgres.ErrPoolAcquireTimeout) {
			writePoolTimeoutError(c)
			return
		}
		h.logger.Error("create rider failed", "request_id", getRequestID(c), "error", err)
		writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to create rider")
		return
	}

	c.JSON(http.StatusCreated, r)
}

func (h *riderHandler) getRider(c *gin.Context) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		writeError(c, http.StatusBadRequest, "INVALID_RIDER_ID", "rider id must be a valid UUID")
		return
	}

	claims, ok := getClaims(c)
	if !ok {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing authentication claims")
		return
	}
	if claims.Role != auth.RoleAdmin && !(claims.Role == auth.RoleRider && claims.Subject == id.String()) {
		writeError(c, http.StatusForbidden, "FORBIDDEN", "insufficient permissions for rider resource")
		return
	}

	r, err := h.store.GetByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, rider.ErrNotFound) {
			writeError(c, http.StatusNotFound, "RIDER_NOT_FOUND", "rider not found")
			return
		}
		if errors.Is(err, postgres.ErrPoolAcquireTimeout) {
			writePoolTimeoutError(c)
			return
		}
		h.logger.Error("get rider failed", "request_id", getRequestID(c), "rider_id", id.String(), "error", err)
		writeError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to fetch rider")
		return
	}

	c.JSON(http.StatusOK, r)
}
