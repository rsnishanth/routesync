package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

const readinessCheckTimeout = 1 * time.Second

// Pinger checks connectivity to a backing dependency.
type Pinger interface {
	Ping(ctx context.Context) error
}

// PingerFunc adapts a function to the Pinger interface.
type PingerFunc func(ctx context.Context) error

// Ping calls the underlying function.
func (f PingerFunc) Ping(ctx context.Context) error {
	return f(ctx)
}

type healthHandler struct {
	logger   *slog.Logger
	postgres Pinger
	redis    Pinger
}

type readyResponse struct {
	Status       string            `json:"status"`
	Failed       []string          `json:"failed,omitempty"`
	Dependencies map[string]string `json:"dependencies"`
}

func (h *healthHandler) healthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (h *healthHandler) readyz(c *gin.Context) {
	checks := []struct {
		name   string
		pinger Pinger
	}{
		{name: "postgres", pinger: h.postgres},
		{name: "redis", pinger: h.redis},
	}

	results := make([]error, len(checks))
	var wg sync.WaitGroup
	wg.Add(len(checks))
	for i, chk := range checks {
		go func(idx int, name string, p Pinger) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(c.Request.Context(), readinessCheckTimeout)
			defer cancel()
			results[idx] = p.Ping(ctx)
		}(i, chk.name, chk.pinger)
	}
	wg.Wait()

	deps := make(map[string]string, len(checks))
	var failed []string
	for i, chk := range checks {
		if results[i] != nil {
			deps[chk.name] = "unavailable"
			failed = append(failed, chk.name)
			h.logger.Warn("readiness check failed",
				"dependency", chk.name,
				"error", results[i].Error(),
			)
		} else {
			deps[chk.name] = "ok"
		}
	}

	if len(failed) > 0 {
		c.JSON(http.StatusServiceUnavailable, readyResponse{
			Status:       "unavailable",
			Failed:       failed,
			Dependencies: deps,
		})
		return
	}

	c.JSON(http.StatusOK, readyResponse{
		Status:       "ok",
		Dependencies: deps,
	})
}
