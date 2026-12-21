package httpapi

import (
	"context"
	"hash/fnv"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
)

const rateLimiterShards = 32

type rateLimiterShard struct {
	mu      sync.Mutex
	buckets map[string]*tokenBucket
}

// DriverRateLimiter enforces an in-memory per-driver token bucket sharded to reduce lock contention.
type DriverRateLimiter struct {
	rps      float64
	burst    float64
	now      func() time.Time
	shards   [rateLimiterShards]rateLimiterShard
	onReject atomic.Pointer[func()]
}

// SetOnReject sets an optional callback invoked whenever a request is rejected with 429.
func (l *DriverRateLimiter) SetOnReject(fn func()) {
	if fn == nil {
		l.onReject.Store(nil)
		return
	}
	l.onReject.Store(&fn)
}

type tokenBucket struct {
	tokens     float64
	lastRefill time.Time
}

// NewDriverRateLimiter constructs a sharded token-bucket limiter allowing rps sustained requests with burst capacity.
func NewDriverRateLimiter(rps, burst int) *DriverRateLimiter {
	if rps < 1 {
		rps = 2
	}
	if burst < 1 {
		burst = 5
	}
	l := &DriverRateLimiter{
		rps:   float64(rps),
		burst: float64(burst),
		now:   time.Now,
	}
	for i := range l.shards {
		l.shards[i].buckets = make(map[string]*tokenBucket)
	}
	return l
}

func (l *DriverRateLimiter) shardFor(key string) *rateLimiterShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &l.shards[h.Sum32()%rateLimiterShards]
}

// Allow consumes one token for key if available.
func (l *DriverRateLimiter) Allow(key string) bool {
	now := l.now()
	sh := l.shardFor(key)

	sh.mu.Lock()
	defer sh.mu.Unlock()

	b, ok := sh.buckets[key]
	if !ok {
		sh.buckets[key] = &tokenBucket{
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
			if cb := l.onReject.Load(); cb != nil && *cb != nil {
				(*cb)()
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

	removed := 0
	for i := range l.shards {
		sh := &l.shards[i]
		sh.mu.Lock()
		for k, b := range sh.buckets {
			if b.lastRefill.Before(cutoff) {
				delete(sh.buckets, k)
				removed++
			}
		}
		sh.mu.Unlock()
	}
	return removed
}

// Len returns the current number of tracked limiter buckets.
func (l *DriverRateLimiter) Len() int {
	total := 0
	for i := range l.shards {
		sh := &l.shards[i]
		sh.mu.Lock()
		total += len(sh.buckets)
		sh.mu.Unlock()
	}
	return total
}
