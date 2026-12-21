package httpapi

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

// DriverRateLimiter enforces an in-memory per-driver token bucket.
type DriverRateLimiter struct {
	mu       sync.Mutex
	rps      float64
	burst    float64
	now      func() time.Time
	buckets  map[string]*tokenBucket
	onReject func()
}

// SetOnReject sets an optional callback invoked whenever a request is rejected with 429.
func (l *DriverRateLimiter) SetOnReject(fn func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.onReject = fn
}

type tokenBucket struct {
	tokens     float64
	lastRefill time.Time
}

// NewDriverRateLimiter constructs a token-bucket limiter allowing rps sustained requests with burst capacity.
func NewDriverRateLimiter(rps, burst int) *DriverRateLimiter {
	if rps < 1 {
		rps = 2
	}
	if burst < 1 {
		burst = 5
	}
	return &DriverRateLimiter{
		rps:     float64(rps),
		burst:   float64(burst),
		now:     time.Now,
		buckets: make(map[string]*tokenBucket),
	}
}

// Allow consumes one token for key if available.
func (l *DriverRateLimiter) Allow(key string) bool {
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()

	b, ok := l.buckets[key]
	if !ok {
		l.buckets[key] = &tokenBucket{
			tokens:     l.burst - 1,
			lastRefill: now,
		}
		return true
	}

	elapsed := now.Sub(b.lastRefill).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * l.rps
		if b.tokens > l.burst {
			b.tokens = l.burst
		}
		b.lastRefill = now
	}

	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Middleware rejects requests exceeding the caller's token bucket with 429 and the standard error body.
func (l *DriverRateLimiter) Middleware(keyFn func(*gin.Context) string) gin.HandlerFunc {
	return func(c *gin.Context) {
		key := keyFn(c)
		if key == "" || !l.Allow(key) {
			l.mu.Lock()
			cb := l.onReject
			l.mu.Unlock()
			if cb != nil {
				cb()
			}
			c.Writer.Header().Set("Retry-After", "1")
			writeError(c, http.StatusTooManyRequests, "RATE_LIMITED", "too many requests; slow down and retry")
			return
		}
		c.Next()
	}
}

// StartEviction periodically removes idle bucket entries unseen for more than maxIdle.
// It stops cleanly when ctx is cancelled.
func (l *DriverRateLimiter) StartEviction(ctx context.Context, interval, maxIdle time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	if maxIdle <= 0 {
		maxIdle = 10 * time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.EvictIdle(maxIdle)
		}
	}
}

// EvictIdle removes bucket entries whose lastRefill is strictly older than maxIdle relative to now.
func (l *DriverRateLimiter) EvictIdle(maxIdle time.Duration) int {
	cutoff := l.now().Add(-maxIdle)

	l.mu.Lock()
	defer l.mu.Unlock()

	removed := 0
	for k, b := range l.buckets {
		if b.lastRefill.Before(cutoff) {
			delete(l.buckets, k)
			removed++
		}
	}
	return removed
}

// Len returns the current number of tracked limiter buckets.
func (l *DriverRateLimiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}
