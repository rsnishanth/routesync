package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/metrics"
)

const (
	defaultRequestTimeout = 2 * time.Second
	defaultMaxBodyBytes   = 128 * 1024 // 128 KB cap on HTTP request bodies
)

// RouterDeps holds explicit dependencies for constructing the Gin router.
type RouterDeps struct {
	Logger             *slog.Logger
	Postgres           Pinger
	Redis              Pinger
	Verifier           auth.TokenVerifier
	Drivers            DriverStore
	Riders             RiderStore
	Trips              TripService
	WSTickets          WSTicketStore
	WSHub              WSHubServer
	LocationIngestor   LocationIngestor
	AvailSync          AvailabilitySyncer
	RateLimiter        *DriverRateLimiter
	Metrics            *metrics.Metrics
	LocationMaxBatch   int
	MaxInflightMatches int
	WSAllowedOrigins   []string
}

// NewRouter constructs the Gin HTTP router with Phase 1 health checks, Phase 2 driver routes,
// Phase 3 location ingestion, and Phase 4 rider/trip routes.
func NewRouter(deps RouterDeps) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(requestIDMiddleware())
	r.Use(maxBodyBytesMiddleware(defaultMaxBodyBytes))
	r.Use(requestTimeoutMiddleware(defaultRequestTimeout))
	r.Use(requestLogger(deps.Logger, deps.Metrics))

	h := &healthHandler{
		logger:   deps.Logger,
		postgres: deps.Postgres,
		redis:    deps.Redis,
	}

	r.GET("/healthz", h.healthz)
	r.GET("/readyz", h.readyz)

	var wsh *wsHandler
	if deps.WSTickets != nil && deps.WSHub != nil {
		wsh = &wsHandler{
			logger:         deps.Logger,
			tickets:        deps.WSTickets,
			hub:            deps.WSHub,
			allowedOrigins: deps.WSAllowedOrigins,
		}
		r.GET("/v1/ws", wsh.connect)
	}

	hasV1 := deps.Drivers != nil || deps.Riders != nil || deps.Trips != nil || deps.LocationIngestor != nil || wsh != nil
	if deps.Verifier != nil && hasV1 {
		v1 := r.Group("/v1")
		v1.Use(authMiddleware(deps.Verifier))
		{
			if wsh != nil {
				v1.POST("/ws/ticket", requireRoles(auth.RoleRider, auth.RoleDriver), wsh.issueTicket)
			}
			if deps.Drivers != nil {
				dh := &driverHandler{
					logger:    deps.Logger,
					store:     deps.Drivers,
					availSync: deps.AvailSync,
				}
				v1.POST("/drivers", requireRoles(auth.RoleAdmin), dh.createDriver)
				v1.GET("/drivers/:id", requireRoles(auth.RoleAdmin, auth.RoleDriver), dh.getDriver)
				v1.PUT("/drivers/:id/availability", requireRoles(auth.RoleAdmin, auth.RoleDriver), dh.setAvailability)
			}
			if deps.Riders != nil {
				rh := &riderHandler{
					logger: deps.Logger,
					store:  deps.Riders,
				}
				v1.POST("/riders", requireRoles(auth.RoleAdmin), rh.createRider)
				v1.GET("/riders/:id", requireRoles(auth.RoleAdmin, auth.RoleRider), rh.getRider)
			}
			if deps.Trips != nil {
				th := newTripHandler(deps.Logger, deps.Trips, deps.MaxInflightMatches, deps.Metrics)
				v1.POST("/trips", requireRoles(auth.RoleRider), th.createTrip)
				v1.GET("/trips/active", requireRoles(auth.RoleRider, auth.RoleDriver), th.getActiveTrip)
				v1.GET("/trips/:id", requireRoles(auth.RoleAdmin, auth.RoleRider, auth.RoleDriver), th.getTrip)
				v1.POST("/trips/:id/accept", requireRoles(auth.RoleDriver), th.acceptOffer)
				v1.POST("/trips/:id/decline", requireRoles(auth.RoleDriver), th.declineOffer)
				v1.POST("/trips/:id/start", requireRoles(auth.RoleDriver), th.startTrip)
				v1.POST("/trips/:id/complete", requireRoles(auth.RoleDriver), th.completeTrip)
				v1.POST("/trips/:id/cancel", requireRoles(auth.RoleRider), th.cancelTrip)
			}
			if deps.LocationIngestor != nil {
				maxBatch := deps.LocationMaxBatch
				if maxBatch <= 0 {
					maxBatch = 50
				}
				lh := &locationHandler{
					logger:   deps.Logger,
					ingestor: deps.LocationIngestor,
					metrics:  deps.Metrics,
					maxBatch: maxBatch,
				}
				handlers := []gin.HandlerFunc{requireRoles(auth.RoleDriver)}
				if deps.RateLimiter != nil {
					if deps.Metrics != nil {
						deps.RateLimiter.SetOnReject(deps.Metrics.IncRateLimitRejection)
					}
					handlers = append(handlers, deps.RateLimiter.Middleware(func(c *gin.Context) string {
						claims, ok := getClaims(c)
						if !ok {
							return ""
						}
						return claims.Subject
					}))
				}
				handlers = append(handlers, lh.ingest)
				v1.PUT("/drivers/location", handlers...)
			}
		}
	}

	return r
}

func maxBodyBytesMiddleware(limit int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Body != nil && limit > 0 {
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
		}
		c.Next()
	}
}

func requestTimeoutMiddleware(timeout time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), timeout)
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

func requestLogger(logger *slog.Logger, m *metrics.Metrics) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		elapsed := time.Since(start)
		route := c.FullPath()
		if route != "/v1/ws" {
			m.ObserveHTTPRequest(c.Request.Method, route, c.Writer.Status(), elapsed)
		}
		logger.Info("http request",
			"request_id", getRequestID(c),
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"duration_ms", elapsed.Milliseconds(),
		)
	}
}
