package httpapi

import (
	"context"
	"log/slog"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rsnishanth/routesync/internal/auth"
)

const defaultRequestTimeout = 2 * time.Second

// RouterDeps holds explicit dependencies for constructing the Gin router.
type RouterDeps struct {
	Logger   *slog.Logger
	Postgres Pinger
	Redis    Pinger
	Verifier auth.TokenVerifier
	Drivers  DriverStore
}

// NewRouter constructs the Gin HTTP router with Phase 1 health checks and Phase 2 driver routes.
func NewRouter(deps RouterDeps) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(requestIDMiddleware())
	r.Use(requestTimeoutMiddleware(defaultRequestTimeout))
	r.Use(requestLogger(deps.Logger))

	h := &healthHandler{
		logger:   deps.Logger,
		postgres: deps.Postgres,
		redis:    deps.Redis,
	}

	r.GET("/healthz", h.healthz)
	r.GET("/readyz", h.readyz)

	if deps.Drivers != nil && deps.Verifier != nil {
		dh := &driverHandler{
			logger: deps.Logger,
			store:  deps.Drivers,
		}
		v1 := r.Group("/v1")
		v1.Use(authMiddleware(deps.Verifier))
		{
			v1.POST("/drivers", requireRoles(auth.RoleAdmin), dh.createDriver)
			v1.GET("/drivers/:id", requireRoles(auth.RoleAdmin, auth.RoleDriver), dh.getDriver)
			v1.PUT("/drivers/:id/availability", requireRoles(auth.RoleAdmin, auth.RoleDriver), dh.setAvailability)
		}
	}

	return r
}

func requestTimeoutMiddleware(timeout time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), timeout)
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

func requestLogger(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		logger.Info("http request",
			"request_id", getRequestID(c),
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}
}
