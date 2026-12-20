package httpapi

import (
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

// DriverRateLimiter enforces an in-memory per-driver token bucket.
type DriverRateLimiter struct {
	mu      sync.Mutex
	rps     float64
	burst   float64
	now     func() time.Time
	buckets map[string]*tokenBucket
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
			c.Writer.Header().Set("Retry-After", "1")
			writeError(c, http.StatusTooManyRequests, "RATE_LIMITED", "too many requests; slow down and retry")
			return
		}
		c.Next()
	}
}
