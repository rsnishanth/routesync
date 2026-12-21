package location_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/location"
)

type fakeReconcilerPG struct {
	available     []driver.AvailableDriverSummary
	syncedIDs     []uuid.UUID
	markedOffline []uuid.UUID
}

func (f *fakeReconcilerPG) ListAvailableBatch(_ context.Context, hasCursor bool, _ *time.Time, _ uuid.UUID, _ int) ([]driver.AvailableDriverSummary, error) {
	if hasCursor {
		return nil, nil
	}
	return f.available, nil
}
func (f *fakeReconcilerPG) UpdateLastSeenBatch(_ context.Context, ids []uuid.UUID, _ []time.Time) error {
	f.syncedIDs = append(f.syncedIDs, ids...)
	return nil
}
func (f *fakeReconcilerPG) MarkStaleOffline(_ context.Context, ids []uuid.UUID) (int64, error) {
	f.markedOffline = append(f.markedOffline, ids...)
	return int64(len(ids)), nil
}

type fakeReconcilerRedis struct {
	evicted        int
	inGeo          []bool
	seenTimes      []*time.Time
	removedOffline []uuid.UUID
}

func (f *fakeReconcilerRedis) EvictExpired(context.Context, time.Time, int64) (int, error) {
	return f.evicted, nil
}
func (f *fakeReconcilerRedis) CheckGeoAndSeen(context.Context, []uuid.UUID) ([]bool, []*time.Time, error) {
	return f.inGeo, f.seenTimes, nil
}
func (f *fakeReconcilerRedis) RemoveOfflineDrivers(_ context.Context, ids []uuid.UUID) error {
	f.removedOffline = append(f.removedOffline, ids...)
	return nil
}

func TestReconciler_ReconcileOnce_SyncsActivePreservesFreshMarksStaleOffline(t *testing.T) {
	now := time.Now().UTC()
	freshTime := now.Add(-5 * time.Second)
	oldTime := now.Add(-60 * time.Second)

	activeID := uuid.New()
	justOnlineID := uuid.New()
	staleID := uuid.New()

	pg := &fakeReconcilerPG{
		available: []driver.AvailableDriverSummary{
			{ID: activeID, LastSeenAt: &oldTime, UpdatedAt: oldTime},
			{ID: justOnlineID, LastSeenAt: nil, UpdatedAt: oldTime},
			{ID: staleID, LastSeenAt: &oldTime, UpdatedAt: oldTime},
		},
	}
	rdb := &fakeReconcilerRedis{
		evicted:   1,
		inGeo:     []bool{true, false, false},
		seenTimes: []*time.Time{&freshTime, &freshTime, nil},
	}

	rec := location.NewReconciler(pg, rdb, nil, 10*time.Second, 30*time.Second)
	stats, err := rec.ReconcileOnce(context.Background())
	if err != nil {
		t.Fatalf("ReconcileOnce error: %v", err)
	}
	if stats.RedisEvicted != 1 || stats.LastSeenSync != 1 || stats.MarkedOff != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if len(pg.syncedIDs) != 1 || pg.syncedIDs[0] != activeID {
		t.Fatalf("expected activeID synced, got %v", pg.syncedIDs)
	}
	if len(pg.markedOffline) != 1 || pg.markedOffline[0] != staleID {
		t.Fatalf("expected staleID marked offline in PG, got %v", pg.markedOffline)
	}
	if len(rdb.removedOffline) != 1 || rdb.removedOffline[0] != staleID {
		t.Fatalf("expected staleID removed from Redis offline sets, got %v", rdb.removedOffline)
	}
}
