package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func TestDriverRateLimiter_429UsesStandardErrorBody(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	limiter := NewDriverRateLimiter(2, 5)
	base := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	limiter.now = func() time.Time { return base }

	r := gin.New()
	r.Use(requestIDMiddleware())
	r.PUT("/test", limiter.Middleware(func(c *gin.Context) string {
		return "driver-1"
	}), func(c *gin.Context) {
		c.Status(http.StatusAccepted)
	})

	// First 5 requests consume burst=5 and pass.
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodPut, "/test", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("request %d: expected 202, got %d", i+1, rec.Code)
		}
	}

	// 6th request exceeds burst -> 429 with standard error body.
	req := httptest.NewRequest(http.MethodPut, "/test", nil)
	req.Header.Set("X-Request-ID", "rl-req-429")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") != "1" {
		t.Errorf("expected Retry-After: 1, got %q", rec.Header().Get("Retry-After"))
	}

	var body struct {
		Error struct {
			Code      string `json:"code"`
			Message   string `json:"message"`
			RequestID string `json:"request_id"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON body: %v (%s)", err, rec.Body.String())
	}
	if body.Error.Code != "RATE_LIMITED" {
		t.Errorf("expected error.code=RATE_LIMITED, got %q", body.Error.Code)
	}
	if body.Error.Message == "" {
		t.Errorf("expected non-empty error.message")
	}
	if body.Error.RequestID == "rl-req-429" {
		t.Errorf("expected client X-Request-ID to be ignored")
	}
	if parsed, err := uuid.Parse(body.Error.RequestID); err != nil || parsed.Version() != 4 {
		t.Errorf("expected server-generated UUIDv4 error.request_id, got %q (err=%v)", body.Error.RequestID, err)
	}

	// Advance clock by 500ms -> 1 token refills at 2 rps -> request allowed.
	limiter.now = func() time.Time { return base.Add(500 * time.Millisecond) }
	req2 := httptest.NewRequest(http.MethodPut, "/test", nil)
	rec2 := httptest.NewRecorder()
	r.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("expected 202 after refill, got %d", rec2.Code)
	}
}

func TestDriverRateLimiter_EvictIdleAndStopViaContext(t *testing.T) {
	limiter := NewDriverRateLimiter(2, 5)
	base := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	limiter.now = func() time.Time { return base }

	if !limiter.Allow("stale-driver") {
		t.Fatal("expected stale-driver first request to pass")
	}

	// Advance 11 minutes; fresh-driver arrives now.
	limiter.now = func() time.Time { return base.Add(11 * time.Minute) }
	if !limiter.Allow("fresh-driver") {
		t.Fatal("expected fresh-driver first request to pass")
	}

	removed := limiter.EvictIdle(10 * time.Minute)
	if removed != 1 {
		t.Fatalf("expected 1 evicted entry, got %d", removed)
	}
	if limiter.Len() != 1 {
		t.Fatalf("expected 1 remaining entry, got %d", limiter.Len())
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		limiter.StartEviction(ctx, 10*time.Millisecond, 10*time.Minute)
	}()
	cancel()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("expected StartEviction to stop on context cancellation")
	}
}
