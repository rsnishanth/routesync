package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestRequestTimeoutMiddleware(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)

	t.Run("sets ~2s deadline on request context", func(t *testing.T) {
		r := gin.New()
		r.Use(requestTimeoutMiddleware(defaultRequestTimeout))

		var hasDeadline bool
		var remaining time.Duration
		r.GET("/deadline", func(c *gin.Context) {
			dl, ok := c.Request.Context().Deadline()
			hasDeadline = ok
			remaining = time.Until(dl)
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/deadline", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if !hasDeadline {
			t.Fatalf("expected request context to have a deadline")
		}
		if remaining <= 1*time.Second || remaining > defaultRequestTimeout+100*time.Millisecond {
			t.Fatalf("expected deadline near %s, got remaining=%s", defaultRequestTimeout, remaining)
		}
	})

	t.Run("cancels slow handler context when deadline expires", func(t *testing.T) {
		r := gin.New()
		r.Use(requestTimeoutMiddleware(50 * time.Millisecond))

		var gotErr error
		r.GET("/slow", func(c *gin.Context) {
			select {
			case <-c.Request.Context().Done():
				gotErr = c.Request.Context().Err()
				c.Status(http.StatusGatewayTimeout)
			case <-time.After(1 * time.Second):
				c.Status(http.StatusOK)
			}
		})

		req := httptest.NewRequest(http.MethodGet, "/slow", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if gotErr != context.DeadlineExceeded {
			t.Fatalf("expected context.DeadlineExceeded, got %v", gotErr)
		}
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("expected 504, got %d", rec.Code)
		}
	})
}
