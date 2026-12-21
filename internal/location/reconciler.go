package location

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/metrics"
)

const (
	defaultReconcileBatchSize   = 500
	defaultReconcileTickTimeout = 5 * time.Second
)

// ReconcilerPGStore defines the PostgreSQL operations needed by Reconciler.
type ReconcilerPGStore interface {
	ListAvailableBatch(ctx context.Context, hasCursor bool, afterLastSeen *time.Time, afterID uuid.UUID, limit int) ([]driver.AvailableDriverSummary, error)
	UpdateLastSeenBatch(ctx context.Context, ids []uuid.UUID, seenAt []time.Time) error
	MarkStaleOffline(ctx context.Context, ids []uuid.UUID) (int64, error)
}

// ReconcilerRedisStore defines the Redis operations needed by Reconciler.
type ReconcilerRedisStore interface {
	EvictExpired(ctx context.Context, cutoff time.Time, batchSize int64) (int, error)
	CheckGeoAndSeen(ctx context.Context, ids []uuid.UUID) ([]bool, []*time.Time, error)
	RemoveOfflineDrivers(ctx context.Context, ids []uuid.UUID) error
}

// ReconcileStats reports the outcome of one reconciliation pass.
type ReconcileStats struct {
	RedisEvicted int
	LastSeenSync int
	MarkedOff    int64
}

// Reconciler periodically evicts expired Redis heartbeats and reconciles AVAILABLE drivers
// in PostgreSQL against drivers:geo. It never modifies ON_TRIP drivers.
type Reconciler struct {
	pg        ReconcilerPGStore
	redis     ReconcilerRedisStore
	logger    *slog.Logger
	metrics   *metrics.Metrics
	interval  time.Duration
	staleTTL  time.Duration
	batchSize int
	now       func() time.Time
}

// NewReconciler constructs a Reconciler.
func NewReconciler(pg ReconcilerPGStore, redis ReconcilerRedisStore, logger *slog.Logger, interval, staleTTL time.Duration) *Reconciler {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	if staleTTL <= 0 {
		staleTTL = 30 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Reconciler{
		pg:        pg,
		redis:     redis,
		logger:    logger,
		interval:  interval,
		staleTTL:  staleTTL,
		batchSize: defaultReconcileBatchSize,
		now:       time.Now,
	}
}

// SetMetrics attaches Prometheus metrics to the reconciler.
func (r *Reconciler) SetMetrics(m *metrics.Metrics) {
	r.metrics = m
}

// Run ticks every interval until ctx is cancelled.
func (r *Reconciler) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tickCtx, cancel := context.WithTimeout(ctx, defaultReconcileTickTimeout)
			stats, err := r.ReconcileOnce(tickCtx)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				r.logger.Warn("reconciler tick failed", "error", err)
				continue
			}
			if stats.RedisEvicted > 0 || stats.MarkedOff > 0 {
				r.logger.Info("reconciler tick completed",
					"redis_evicted", stats.RedisEvicted,
					"last_seen_synced", stats.LastSeenSync,
					"marked_offline", stats.MarkedOff,
				)
			}
		}
	}
}

// ReconcileOnce executes a single reconciliation pass:
// 1. Evicts expired heartbeats (> STALE_DRIVER_TTL) from Redis for non-ON_TRIP drivers.
// 2. Iterates PostgreSQL AVAILABLE drivers in batches of 500 ordered by last_seen_at ASC NULLS FIRST, id ASC.
// 3. Updates PostgreSQL last_seen_at from fresh drivers:seen scores (no GPS coordinates written to PG).
// 4. Marks AVAILABLE drivers OFFLINE when missing from drivers:geo and stale (> STALE_DRIVER_TTL).
func (r *Reconciler) ReconcileOnce(ctx context.Context) (ReconcileStats, error) {
	cutoff := r.now().UTC().Add(-r.staleTTL)
	var stats ReconcileStats

	evicted, err := r.redis.EvictExpired(ctx, cutoff, int64(r.batchSize))
	if err != nil {
		return stats, err
	}
	stats.RedisEvicted = evicted

	var (
		hasCursor     bool
		afterLastSeen *time.Time
		afterID       uuid.UUID
	)

	for {
		batch, err := r.pg.ListAvailableBatch(ctx, hasCursor, afterLastSeen, afterID, r.batchSize)
		if err != nil {
			return stats, err
		}
		if len(batch) == 0 {
			break
		}

		ids := make([]uuid.UUID, len(batch))
		for i, d := range batch {
			ids[i] = d.ID
		}

		inGeo, seenTimes, err := r.redis.CheckGeoAndSeen(ctx, ids)
		if err != nil {
			return stats, err
		}

		var (
			syncIDs   []uuid.UUID
			syncTimes []time.Time
			staleIDs  []uuid.UUID
		)

		for i, d := range batch {
			seenAt := seenTimes[i]
			if inGeo[i] {
				if seenAt != nil && (d.LastSeenAt == nil || seenAt.After(*d.LastSeenAt)) {
					syncIDs = append(syncIDs, d.ID)
					syncTimes = append(syncTimes, *seenAt)
				}
				continue
			}

			// Driver is missing from drivers:geo.
			// If they have a fresh drivers:seen timestamp (e.g. just toggled AVAILABLE before first ping),
			// leave them AVAILABLE until that timestamp ages past STALE_DRIVER_TTL.
			if seenAt != nil && !seenAt.Before(cutoff) {
				continue
			}

			effectiveLastSeen := d.UpdatedAt
			if d.LastSeenAt != nil {
				effectiveLastSeen = *d.LastSeenAt
			}
			if effectiveLastSeen.Before(cutoff) {
				staleIDs = append(staleIDs, d.ID)
			}
		}

		if len(syncIDs) > 0 {
			if err := r.pg.UpdateLastSeenBatch(ctx, syncIDs, syncTimes); err != nil {
				return stats, err
			}
			stats.LastSeenSync += len(syncIDs)
		}

		if len(staleIDs) > 0 {
			affected, err := r.pg.MarkStaleOffline(ctx, staleIDs)
			if err != nil {
				return stats, err
			}
			stats.MarkedOff += affected
			r.metrics.AddStaleReconciled("marked_offline", affected)
			if skipped := int64(len(staleIDs)) - affected; skipped > 0 {
				r.metrics.AddStaleReconciled("skipped", skipped)
			}
			if err := r.redis.RemoveOfflineDrivers(ctx, staleIDs); err != nil {
				r.logger.Warn("failed to remove reconciled offline drivers from redis", "error", err)
			}
		}

		if len(batch) < r.batchSize {
			break
		}
		last := batch[len(batch)-1]
		hasCursor = true
		afterLastSeen = last.LastSeenAt
		afterID = last.ID
	}

	return stats, nil
}
