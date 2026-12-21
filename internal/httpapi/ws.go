package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/ws"
)

// WSTicketStore abstracts single-use ticket issuance and redemption for handlers and tests.
type WSTicketStore interface {
	Issue(ctx context.Context, role auth.Role, userID uuid.UUID) (ticket string, expiresInS int, err error)
	Redeem(ctx context.Context, ticket string) (ws.TicketClaims, error)
}

// WSHubServer abstracts WebSocket connection serving for handlers and tests.
type WSHubServer interface {
	Serve(ctx context.Context, key ws.UserKey, conn *websocket.Conn)
}

type wsHandler struct {
	logger         *slog.Logger
	tickets        WSTicketStore
	hub            WSHubServer
	allowedOrigins []string
}

func (h *wsHandler) issueTicket(c *gin.Context) {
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

	ticket, expiresInS, err := h.tickets.Issue(c.Request.Context(), claims.Role, userID)
	if err != nil {
		h.logger.Error("issue ws ticket failed",
			"request_id", getRequestID(c),
			"role", string(claims.Role),
			"user_id", userID.String(),
			"error", err,
		)
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "ticket store temporarily unavailable")
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"ticket":       ticket,
		"expires_in_s": expiresInS,
	})
}

func (h *wsHandler) connect(c *gin.Context) {
	// Never log the raw ticket query parameter.
	ticket := c.Query("ticket")
	claims, err := h.tickets.Redeem(c.Request.Context(), ticket)
	if err != nil {
		if errors.Is(err, ws.ErrInvalidTicket) {
			writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "invalid, expired, or reused websocket ticket")
			return
		}
		h.logger.Error("redeem ws ticket failed",
			"request_id", getRequestID(c),
			"error", err,
		)
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "ticket store temporarily unavailable")
		return
	}

	userKey := ws.UserKey{Role: claims.Role, ID: claims.UserID}
	if limiter, ok := h.hub.(interface{ CanAccept(ws.UserKey) bool }); ok && !limiter.CanAccept(userKey) {
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusTooManyRequests, "TOO_MANY_CONNECTIONS", "websocket connection limit exceeded")
		return
	}

	var acceptOpts *websocket.AcceptOptions
	if len(h.allowedOrigins) > 0 {
		acceptOpts = &websocket.AcceptOptions{
			OriginPatterns: h.allowedOrigins,
		}
	}
	conn, err := websocket.Accept(c.Writer, c.Request, acceptOpts)
	if err != nil {
		h.logger.Warn("ws accept failed",
			"request_id", getRequestID(c),
			"role", string(claims.Role),
			"user_id", claims.UserID.String(),
			"error", err,
		)
		return
	}

	// Detach from the 2s HTTP request timeout middleware and from root ctx cancellation so
	// graceful shutdown can explicitly send close frame 1001 via hub.CloseAll before draining.
	h.hub.Serve(context.Background(), userKey, conn)
}
