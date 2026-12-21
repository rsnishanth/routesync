package location

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/metrics"
)

const (
	// EpochKey is the fixed Redis sentinel key guarding spatial index consistency.
	EpochKey = "routesync:epoch"
	// GeoKey stores online, non-ON_TRIP driver coordinates.
	GeoKey = "drivers:geo"
	// SeenKey stores driver freshness timestamps scored by server Unix milliseconds.
	SeenKey = "drivers:seen"
	// OnTripGuardKey stores driver IDs currently ON_TRIP so location pings cannot add them to drivers:geo.
	OnTripGuardKey = "drivers:on_trip"
	// AvailableGuardKey stores driver IDs currently AVAILABLE; only members (not in drivers:on_trip) enter drivers:geo.
	AvailableGuardKey = "drivers:available"
	// LastTSKey stores each driver's last-accepted device timestamp (normalized UTC RFC3339Nano).
	LastTSKey = "drivers:last_ts"

	// normalizedTSLayout is fixed-width UTC RFC3339Nano for exact lexicographical ordering in Lua.
	normalizedTSLayout = "2006-01-02T15:04:05.000000000Z"

	// locationIngestLua atomically checks routesync:epoch, filters out-of-order device timestamps,
	// updates drivers:seen with server time, and writes GEOADD only if the driver is in drivers:available
	// and not in drivers:on_trip.
	//
	// KEYS[1]: drivers:geo
	// KEYS[2]: drivers:seen
	// KEYS[3]: drivers:on_trip
	// KEYS[4]: drivers:last_ts
	// KEYS[5]: routesync:epoch
	// KEYS[6]: drivers:available
	// ARGV[1]: driver_id
	// ARGV[2]: expected_epoch
	// ARGV[3]: server_now_ms
	// ARGV[4..]: repeating triples (lat, lng, normalized_utc_rfc3339nano_ts)
	locationIngestLua = `
local cur_epoch = redis.call('GET', KEYS[5])
if (not cur_epoch) or (cur_epoch ~= ARGV[2]) then
    return { -1, cur_epoch or '' }
end

local last_ts = redis.call('HGET', KEYS[4], ARGV[1])
local is_on_trip = redis.call('SISMEMBER', KEYS[3], ARGV[1])
local is_available = redis.call('SISMEMBER', KEYS[6], ARGV[1])
local accepted = 0
local dropped = 0
local newest_lat = nil
local newest_lng = nil

for i = 4, #ARGV, 3 do
    local lat = ARGV[i]
    local lng = ARGV[i + 1]
    local ts = ARGV[i + 2]
    if last_ts ~= false and ts < last_ts then
        dropped = dropped + 1
    else
        last_ts = ts
        newest_lat = lat
        newest_lng = lng
        accepted = accepted + 1
    end
end

if accepted > 0 then
    redis.call('HSET', KEYS[4], ARGV[1], last_ts)
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
    if is_available == 1 and is_on_trip == 0 then
        redis.call('GEOADD', KEYS[1], newest_lng, newest_lat, ARGV[1])
    end
end

return { 1, accepted, dropped }
`

	// matchCandidatesLua checks routesync:epoch, executes GEOSEARCH on drivers:geo,
	// keeps only drivers in drivers:available and not in drivers:on_trip with a fresh drivers:seen score,
	// and lazily evicts expired non-ON_TRIP drivers.
	//
	// KEYS[1]: drivers:geo
	// KEYS[2]: drivers:seen
	// KEYS[3]: drivers:on_trip
	// KEYS[4]: drivers:available
	// KEYS[5]: routesync:epoch
	// ARGV[1]: expected_epoch
	// ARGV[2]: lng
	// ARGV[3]: lat
	// ARGV[4]: radius_km
	// ARGV[5]: count
	// ARGV[6]: cutoff_ms (server_now_ms - stale_ttl_ms)
	matchCandidatesLua = `
local cur_epoch = redis.call('GET', KEYS[5])
if (not cur_epoch) or (cur_epoch ~= ARGV[1]) then
    return { -1, cur_epoch or '' }
end

local results = redis.call('GEOSEARCH', KEYS[1],
    'FROMLONLAT', ARGV[2], ARGV[3],
    'BYRADIUS', ARGV[4], 'km',
    'ASC',
    'COUNT', ARGV[5],
    'WITHDIST'
)

local cutoff = tonumber(ARGV[6])
local out = { 1 }

for i = 1, #results do
    local driver_id = results[i][1]
    local dist_km = tonumber(results[i][2]) or 0
    local is_on_trip = redis.call('SISMEMBER', KEYS[3], driver_id)
    local is_available = redis.call('SISMEMBER', KEYS[4], driver_id)
    if is_on_trip == 0 and is_available == 1 then
        local seen = redis.call('ZSCORE', KEYS[2], driver_id)
        if (not seen) or (tonumber(seen) < cutoff) then
            redis.call('ZREM', KEYS[1], driver_id)
            redis.call('ZREM', KEYS[2], driver_id)
        else
            local dist_m = math.floor(dist_km * 1000 + 0.5)
            out[#out + 1] = driver_id
            out[#out + 1] = dist_m
        end
    end
end

return out
`
)

// ErrEpochRebuilding indicates a Redis epoch rebuild failed during candidate discovery.
var ErrEpochRebuilding = errors.New("redis epoch rebuild failed")

// ErrRedisUnavailable indicates a backing Redis operation failed or timed out.
var ErrRedisUnavailable = errors.New("redis unavailable")

// Candidate represents a fresh, available driver returned by Redis GEOSEARCH.
type Candidate struct {
	DriverID  uuid.UUID
	DistanceM int
}

// Point is a validated driver location update.
type Point struct {
	Lat float64
	Lng float64
	TS  time.Time
}

// IngestResult contains synchronous counts returned by PUT /v1/drivers/location.
type IngestResult struct {
	Accepted          int `json:"accepted"`
	DroppedOutOfOrder int `json:"dropped_out_of_order"`
}

// OnTripLister supplies ON_TRIP driver IDs from PostgreSQL for cold-start hydration and epoch rebuild.
type OnTripLister interface {
	ListOnTripIDs(ctx context.Context) ([]uuid.UUID, error)
}

// AvailableLister supplies AVAILABLE driver IDs from PostgreSQL for cold-start hydration and epoch rebuild.
type AvailableLister interface {
	ListAvailableIDs(ctx context.Context) ([]uuid.UUID, error)
}

// RedisStore manages driver location ingestion, epoch tracking, ON_TRIP guard hydration,
// and availability synchronization against Redis.
type RedisStore struct {
	client    *goredis.Client
	onTrip    OnTripLister
	logger    *slog.Logger
	metrics   *metrics.Metrics
	opTimeout time.Duration
	now       func() time.Time

	epochMu       sync.RWMutex
	expectedEpoch string

	rebuildMu  sync.Mutex
	rebuilding atomic.Bool

	scriptMu       sync.RWMutex
	scriptSHA      string
	matchScriptSHA string

	ready atomic.Bool
}

// NewRedisStore constructs a RedisStore using the provided client, PostgreSQL ON_TRIP source, and per-op timeout.
func NewRedisStore(client *goredis.Client, onTrip OnTripLister, logger *slog.Logger, opTimeout time.Duration) *RedisStore {
	if opTimeout <= 0 {
		opTimeout = 50 * time.Millisecond
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &RedisStore{
		client:    client,
		onTrip:    onTrip,
		logger:    logger,
		opTimeout: opTimeout,
		now:       time.Now,
	}
}

// SetMetrics attaches Prometheus metrics to the Redis location store.
func (s *RedisStore) SetMetrics(m *metrics.Metrics) {
	s.metrics = m
}

// Initialize runs on cold start before /readyz returns 200:
// 1. Loads the location Lua script into Redis to cache its SHA.
// 2. Ensures routesync:epoch exists (SET ... NX with a new UUIDv4) and caches it as expectedEpoch.
// 3. Loads all ON_TRIP drivers from PostgreSQL into the Redis guard set drivers:on_trip.
func (s *RedisStore) Initialize(ctx context.Context) error {
	if err := s.loadScript(ctx); err != nil {
		return fmt.Errorf("load location lua script: %w", err)
	}

	candidateEpoch := uuid.NewString()
	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	_, err := s.client.SetNX(rctx, EpochKey, candidateEpoch, 0).Result()
	cancel()
	if err != nil {
		return fmt.Errorf("initialize %s: %w", EpochKey, err)
	}

	rctx, cancel = context.WithTimeout(ctx, s.opTimeout)
	activeEpoch, err := s.client.Get(rctx, EpochKey).Result()
	cancel()
	if err != nil {
		return fmt.Errorf("read %s: %w", EpochKey, err)
	}

	hydrated, err := s.hydrateOnTrip(ctx)
	if err != nil {
		return fmt.Errorf("hydrate ON_TRIP guard set: %w", err)
	}

	availHydrated, err := s.hydrateAvailable(ctx)
	if err != nil {
		return fmt.Errorf("hydrate AVAILABLE guard set: %w", err)
	}

	s.setExpectedEpoch(activeEpoch)
	s.ready.Store(true)
	s.logger.Info("redis location store initialized",
		"epoch", activeEpoch,
		"on_trip_hydrated", hydrated,
		"available_hydrated", availHydrated,
	)
	return nil
}

// Ready reports whether cold-start epoch initialization and ON_TRIP hydration have completed.
func (s *RedisStore) Ready() bool {
	return s.ready.Load()
}

// IsRebuilding reports whether an epoch rebuild is currently in progress.
func (s *RedisStore) IsRebuilding() bool {
	return s.rebuilding.Load()
}

// ExpectedEpoch returns the currently cached routesync:epoch value.
func (s *RedisStore) ExpectedEpoch() string {
	s.epochMu.RLock()
	defer s.epochMu.RUnlock()
	return s.expectedEpoch
}

func (s *RedisStore) setExpectedEpoch(epoch string) {
	s.epochMu.Lock()
	defer s.epochMu.Unlock()
	s.expectedEpoch = epoch
}

func (s *RedisStore) loadScript(ctx context.Context) error {
	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	sha, err := s.client.ScriptLoad(rctx, locationIngestLua).Result()
	cancel()
	if err != nil {
		return err
	}

	rctx, cancel = context.WithTimeout(ctx, s.opTimeout)
	matchSHA, err := s.client.ScriptLoad(rctx, matchCandidatesLua).Result()
	cancel()
	if err != nil {
		return err
	}

	s.scriptMu.Lock()
	s.scriptSHA = sha
	s.matchScriptSHA = matchSHA
	s.scriptMu.Unlock()
	return nil
}

func (s *RedisStore) getScriptSHA() string {
	s.scriptMu.RLock()
	defer s.scriptMu.RUnlock()
	return s.scriptSHA
}

func (s *RedisStore) getMatchScriptSHA() string {
	s.scriptMu.RLock()
	defer s.scriptMu.RUnlock()
	return s.matchScriptSHA
}

// IngestBatch executes the location ingestion Lua script synchronously for a single driver's batch.
// On an epoch mismatch it runs a singleflight rebuild (re-hydrating ON_TRIP guards from PostgreSQL)
// and retries once with the new epoch.
func (s *RedisStore) IngestBatch(ctx context.Context, driverID string, points []Point) (IngestResult, error) {
	if len(points) == 0 {
		return IngestResult{}, nil
	}

	serverNowMs := s.now().UTC().UnixMilli()
	expected := s.ExpectedEpoch()

	res, curEpoch, mismatch, err := s.execIngestLua(ctx, driverID, expected, serverNowMs, points)
	if err != nil {
		return IngestResult{}, err
	}
	if !mismatch {
		return res, nil
	}

	reason := "changed"
	if curEpoch == "" {
		reason = "missing"
	}
	newEpoch, err := s.rebuildEpoch(ctx, expected, reason)
	if err != nil {
		return IngestResult{}, err
	}

	res, _, mismatch, err = s.execIngestLua(ctx, driverID, newEpoch, s.now().UTC().UnixMilli(), points)
	if err != nil {
		return IngestResult{}, err
	}
	if mismatch {
		return IngestResult{}, fmt.Errorf("epoch mismatch persisted after rebuild")
	}
	return res, nil
}

func (s *RedisStore) execIngestLua(ctx context.Context, driverID, expectedEpoch string, serverNowMs int64, points []Point) (IngestResult, string, bool, error) {
	keys := []string{GeoKey, SeenKey, OnTripGuardKey, LastTSKey, EpochKey, AvailableGuardKey}
	args := make([]any, 0, 3+len(points)*3)
	args = append(args, driverID, expectedEpoch, strconv.FormatInt(serverNowMs, 10))
	for _, p := range points {
		args = append(args,
			strconv.FormatFloat(p.Lat, 'f', -1, 64),
			strconv.FormatFloat(p.Lng, 'f', -1, 64),
			p.TS.UTC().Format(normalizedTSLayout),
		)
	}

	raw, err := s.evalBySHAWithFallback(ctx, keys, args)
	if err != nil {
		return IngestResult{}, "", false, err
	}

	slice, ok := raw.([]any)
	if !ok || len(slice) < 2 {
		return IngestResult{}, "", false, fmt.Errorf("unexpected lua response: %#v", raw)
	}

	code, err := toInt64(slice[0])
	if err != nil {
		return IngestResult{}, "", false, fmt.Errorf("parse lua status code: %w", err)
	}

	if code == -1 {
		curEpoch, _ := slice[1].(string)
		return IngestResult{}, curEpoch, true, nil
	}

	if len(slice) < 3 {
		return IngestResult{}, "", false, fmt.Errorf("unexpected lua ok response: %#v", slice)
	}
	accepted, err := toInt64(slice[1])
	if err != nil {
		return IngestResult{}, "", false, fmt.Errorf("parse accepted count: %w", err)
	}
	dropped, err := toInt64(slice[2])
	if err != nil {
		return IngestResult{}, "", false, fmt.Errorf("parse dropped count: %w", err)
	}

	return IngestResult{
		Accepted:          int(accepted),
		DroppedOutOfOrder: int(dropped),
	}, "", false, nil
}

func (s *RedisStore) evalBySHAWithFallback(ctx context.Context, keys []string, args []any) (any, error) {
	sha := s.getScriptSHA()
	if sha != "" {
		rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
		res, err := s.client.EvalSha(rctx, sha, keys, args...).Result()
		cancel()
		if err == nil {
			return res, nil
		}
		if !isNoScriptErr(err) {
			return nil, fmt.Errorf("%w: evalsha location script: %v", ErrRedisUnavailable, err)
		}
	}

	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	res, err := s.client.Eval(rctx, locationIngestLua, keys, args...).Result()
	cancel()
	if err != nil {
		return nil, fmt.Errorf("%w: eval location script: %v", ErrRedisUnavailable, err)
	}

	// Best-effort refresh of cached SHA after NOSCRIPT fallback.
	if loadErr := s.loadScript(ctx); loadErr != nil {
		s.logger.Warn("failed to reload location lua script SHA", "error", loadErr)
	}
	return res, nil
}

// rebuildEpoch performs a singleflight rebuild when routesync:epoch is missing or changed.
func (s *RedisStore) rebuildEpoch(ctx context.Context, failedEpoch, reason string) (string, error) {
	s.rebuildMu.Lock()
	defer s.rebuildMu.Unlock()

	// Another goroutine already rebuilt since this caller observed failedEpoch.
	if cur := s.ExpectedEpoch(); cur != failedEpoch && cur != "" {
		return cur, nil
	}

	s.rebuilding.Store(true)
	defer s.rebuilding.Store(false)

	start := time.Now()

	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	err := s.client.Del(rctx, GeoKey, SeenKey, LastTSKey, OnTripGuardKey, AvailableGuardKey).Err()
	cancel()
	if err != nil {
		return "", fmt.Errorf("clear redis keys during epoch rebuild: %w", err)
	}

	hydrated, err := s.hydrateOnTrip(ctx)
	if err != nil {
		return "", fmt.Errorf("re-hydrate ON_TRIP guard set during epoch rebuild: %w", err)
	}

	availHydrated, err := s.hydrateAvailable(ctx)
	if err != nil {
		return "", fmt.Errorf("re-hydrate AVAILABLE guard set during epoch rebuild: %w", err)
	}

	newEpoch := uuid.NewString()
	rctx, cancel = context.WithTimeout(ctx, s.opTimeout)
	err = s.client.Set(rctx, EpochKey, newEpoch, 0).Err()
	cancel()
	if err != nil {
		return "", fmt.Errorf("set new %s: %w", EpochKey, err)
	}

	s.setExpectedEpoch(newEpoch)
	s.metrics.IncEpochRebuild(reason)
	s.logger.Warn("redis epoch rebuilt",
		"reason", reason,
		"epoch", newEpoch,
		"on_trip_hydrated", hydrated,
		"available_hydrated", availHydrated,
		"duration_ms", time.Since(start).Milliseconds(),
	)
	return newEpoch, nil
}

const hydrateChunkSize = 1000

func (s *RedisStore) hydrateOnTrip(ctx context.Context) (int, error) {
	if s.onTrip == nil {
		return 0, nil
	}
	ids, err := s.onTrip.ListOnTripIDs(ctx)
	if err != nil {
		return 0, err
	}
	if err := s.saddChunked(ctx, OnTripGuardKey, ids); err != nil {
		return 0, err
	}
	return len(ids), nil
}

func (s *RedisStore) hydrateAvailable(ctx context.Context) (int, error) {
	availLister, ok := s.onTrip.(AvailableLister)
	if !ok || availLister == nil {
		return 0, nil
	}
	ids, err := availLister.ListAvailableIDs(ctx)
	if err != nil {
		return 0, err
	}
	if err := s.saddChunked(ctx, AvailableGuardKey, ids); err != nil {
		return 0, err
	}
	return len(ids), nil
}

func (s *RedisStore) saddChunked(ctx context.Context, key string, ids []uuid.UUID) error {
	for start := 0; start < len(ids); start += hydrateChunkSize {
		end := start + hydrateChunkSize
		if end > len(ids) {
			end = len(ids)
		}
		members := make([]any, end-start)
		for i, id := range ids[start:end] {
			members[i] = id.String()
		}
		rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
		err := s.client.SAdd(rctx, key, members...).Err()
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

// SyncAvailability updates Redis after PostgreSQL has already committed an availability toggle.
// For OFFLINE, the driver is removed from drivers:geo, drivers:seen, drivers:on_trip, and drivers:available.
// For AVAILABLE, the driver is added to drivers:available, removed from drivers:on_trip, and stamped
// in drivers:seen with server time (no unlocated coordinates are written to drivers:geo).
func (s *RedisStore) SyncAvailability(ctx context.Context, driverID uuid.UUID, status driver.AvailabilityStatus) error {
	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	defer cancel()

	id := driverID.String()
	pipe := s.client.Pipeline()
	switch status {
	case driver.StatusOffline:
		pipe.ZRem(rctx, GeoKey, id)
		pipe.ZRem(rctx, SeenKey, id)
		pipe.SRem(rctx, OnTripGuardKey, id)
		pipe.SRem(rctx, AvailableGuardKey, id)
	case driver.StatusAvailable:
		pipe.SAdd(rctx, AvailableGuardKey, id)
		pipe.SRem(rctx, OnTripGuardKey, id)
		pipe.ZAdd(rctx, SeenKey, goredis.Z{
			Score:  float64(s.now().UTC().UnixMilli()),
			Member: id,
		})
	default:
		return nil
	}

	if _, err := pipe.Exec(rctx); err != nil {
		return fmt.Errorf("%w: sync availability: %v", ErrRedisUnavailable, err)
	}
	return nil
}

// EvictExpired removes drivers whose drivers:seen score is older than cutoff from drivers:geo and drivers:seen.
// Drivers present in drivers:on_trip are left untouched in drivers:on_trip.
func (s *RedisStore) EvictExpired(ctx context.Context, cutoff time.Time, batchSize int64) (int, error) {
	if batchSize <= 0 {
		batchSize = 500
	}

	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	expired, err := s.client.ZRangeByScore(rctx, SeenKey, &goredis.ZRangeBy{
		Min:    "-inf",
		Max:    strconv.FormatInt(cutoff.UTC().UnixMilli(), 10),
		Offset: 0,
		Count:  batchSize,
	}).Result()
	cancel()
	if err != nil {
		return 0, fmt.Errorf("scan expired %s: %w", SeenKey, err)
	}
	if len(expired) == 0 {
		return 0, nil
	}

	members := make([]any, len(expired))
	for i, id := range expired {
		members[i] = id
	}

	rctx, cancel = context.WithTimeout(ctx, s.opTimeout)
	onTripFlags, err := s.client.SMIsMember(rctx, OnTripGuardKey, members...).Result()
	cancel()
	if err != nil {
		return 0, fmt.Errorf("check %s membership: %w", OnTripGuardKey, err)
	}

	var toRemove []any
	for i, id := range expired {
		if i < len(onTripFlags) && onTripFlags[i] {
			continue
		}
		toRemove = append(toRemove, id)
	}
	if len(toRemove) == 0 {
		return 0, nil
	}

	rctx, cancel = context.WithTimeout(ctx, s.opTimeout)
	pipe := s.client.Pipeline()
	pipe.ZRem(rctx, GeoKey, toRemove...)
	pipe.ZRem(rctx, SeenKey, toRemove...)
	_, err = pipe.Exec(rctx)
	cancel()
	if err != nil {
		return 0, fmt.Errorf("evict expired drivers from redis: %w", err)
	}
	return len(toRemove), nil
}

// CheckGeoAndSeen checks drivers:geo membership and drivers:seen score (Unix ms) for a batch of driver IDs.
func (s *RedisStore) CheckGeoAndSeen(ctx context.Context, ids []uuid.UUID) ([]bool, []*time.Time, error) {
	if len(ids) == 0 {
		return nil, nil, nil
	}

	members := make([]string, len(ids))
	for i, id := range ids {
		members[i] = id.String()
	}

	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	pipe := s.client.Pipeline()
	geoCmd := pipe.GeoPos(rctx, GeoKey, members...)
	seenCmd := pipe.ZMScore(rctx, SeenKey, members...)
	_, err := pipe.Exec(rctx)
	cancel()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, nil, fmt.Errorf("check geo and seen in redis: %w", err)
	}

	positions, err := geoCmd.Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, nil, fmt.Errorf("geopos %s: %w", GeoKey, err)
	}
	scores, err := seenCmd.Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, nil, fmt.Errorf("zmscore %s: %w", SeenKey, err)
	}

	inGeo := make([]bool, len(ids))
	seenTimes := make([]*time.Time, len(ids))
	for i := range ids {
		if i < len(positions) && positions[i] != nil {
			inGeo[i] = true
		}
		if i < len(scores) && scores[i] > 0 {
			t := time.UnixMilli(int64(scores[i])).UTC()
			seenTimes[i] = &t
		}
	}
	return inGeo, seenTimes, nil
}

// RemoveSeen deletes driver IDs from drivers:seen.
func (s *RedisStore) RemoveSeen(ctx context.Context, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	members := make([]any, len(ids))
	for i, id := range ids {
		members[i] = id.String()
	}
	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	defer cancel()
	if err := s.client.ZRem(rctx, SeenKey, members...).Err(); err != nil {
		return fmt.Errorf("zrem %s: %w", SeenKey, err)
	}
	return nil
}

// RemoveOfflineDrivers removes reconciled offline drivers from drivers:geo, drivers:seen,
// and drivers:available so subsequent pings cannot re-add OFFLINE drivers to drivers:geo.
func (s *RedisStore) RemoveOfflineDrivers(ctx context.Context, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	members := make([]any, len(ids))
	for i, id := range ids {
		members[i] = id.String()
	}
	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	defer cancel()

	pipe := s.client.Pipeline()
	pipe.ZRem(rctx, GeoKey, members...)
	pipe.ZRem(rctx, SeenKey, members...)
	pipe.SRem(rctx, AvailableGuardKey, members...)
	if _, err := pipe.Exec(rctx); err != nil {
		return fmt.Errorf("remove offline drivers from redis: %w", err)
	}
	return nil
}

// FindCandidates runs the matching candidate discovery Lua script against drivers:geo.
// On an epoch mismatch it triggers a singleflight rebuild once and retries; if the rebuild
// fails it returns ErrEpochRebuilding.
func (s *RedisStore) FindCandidates(ctx context.Context, lat, lng, radiusKM float64, count int, staleTTL time.Duration) ([]Candidate, error) {
	if count <= 0 {
		count = 25
	}
	expected := s.ExpectedEpoch()
	candidates, curEpoch, mismatch, err := s.execMatchLua(ctx, expected, lat, lng, radiusKM, count, staleTTL)
	if err != nil {
		return nil, err
	}
	if !mismatch {
		return candidates, nil
	}

	reason := "changed"
	if curEpoch == "" {
		reason = "missing"
	}
	newEpoch, rebuildErr := s.rebuildEpoch(ctx, expected, reason)
	if rebuildErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrEpochRebuilding, rebuildErr)
	}

	candidates, _, mismatch, err = s.execMatchLua(ctx, newEpoch, lat, lng, radiusKM, count, staleTTL)
	if err != nil {
		return nil, err
	}
	if mismatch {
		return nil, ErrEpochRebuilding
	}
	return candidates, nil
}

func (s *RedisStore) execMatchLua(ctx context.Context, expectedEpoch string, lat, lng, radiusKM float64, count int, staleTTL time.Duration) ([]Candidate, string, bool, error) {
	keys := []string{GeoKey, SeenKey, OnTripGuardKey, AvailableGuardKey, EpochKey}
	cutoffMs := s.now().UTC().Add(-staleTTL).UnixMilli()
	args := []any{
		expectedEpoch,
		strconv.FormatFloat(lng, 'f', -1, 64),
		strconv.FormatFloat(lat, 'f', -1, 64),
		strconv.FormatFloat(radiusKM, 'f', -1, 64),
		strconv.Itoa(count),
		strconv.FormatInt(cutoffMs, 10),
	}

	raw, err := s.evalMatchBySHAWithFallback(ctx, keys, args)
	if err != nil {
		return nil, "", false, err
	}

	slice, ok := raw.([]any)
	if !ok || len(slice) < 1 {
		return nil, "", false, fmt.Errorf("unexpected match lua response: %#v", raw)
	}

	code, err := toInt64(slice[0])
	if err != nil {
		return nil, "", false, fmt.Errorf("parse match lua status code: %w", err)
	}
	if code == -1 {
		var curEpoch string
		if len(slice) >= 2 {
			curEpoch, _ = slice[1].(string)
		}
		return nil, curEpoch, true, nil
	}

	out := make([]Candidate, 0, (len(slice)-1)/2)
	for i := 1; i+1 < len(slice); i += 2 {
		idStr, ok := slice[i].(string)
		if !ok {
			continue
		}
		id, parseErr := uuid.Parse(idStr)
		if parseErr != nil {
			continue
		}
		distM, parseErr := toInt64(slice[i+1])
		if parseErr != nil {
			continue
		}
		out = append(out, Candidate{
			DriverID:  id,
			DistanceM: int(distM),
		})
	}
	return out, "", false, nil
}

func (s *RedisStore) evalMatchBySHAWithFallback(ctx context.Context, keys []string, args []any) (any, error) {
	sha := s.getMatchScriptSHA()
	if sha != "" {
		rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
		res, err := s.client.EvalSha(rctx, sha, keys, args...).Result()
		cancel()
		if err == nil {
			return res, nil
		}
		if !isNoScriptErr(err) {
			return nil, fmt.Errorf("%w: evalsha match script: %v", ErrRedisUnavailable, err)
		}
	}

	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	res, err := s.client.Eval(rctx, matchCandidatesLua, keys, args...).Result()
	cancel()
	if err != nil {
		return nil, fmt.Errorf("%w: eval match script: %v", ErrRedisUnavailable, err)
	}

	if loadErr := s.loadScript(ctx); loadErr != nil {
		s.logger.Warn("failed to reload lua script SHAs", "error", loadErr)
	}
	return res, nil
}

// MarkDriverClaimed runs post-commit after a trip claims a driver:
// SADD drivers:on_trip, SREM drivers:available, ZREM drivers:geo.
func (s *RedisStore) MarkDriverClaimed(ctx context.Context, driverID uuid.UUID) error {
	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	defer cancel()

	id := driverID.String()
	pipe := s.client.Pipeline()
	pipe.SAdd(rctx, OnTripGuardKey, id)
	pipe.SRem(rctx, AvailableGuardKey, id)
	pipe.ZRem(rctx, GeoKey, id)
	if _, err := pipe.Exec(rctx); err != nil {
		return fmt.Errorf("%w: mark driver claimed: %v", ErrRedisUnavailable, err)
	}
	return nil
}

// MarkDriverReleasedAvailable runs post-commit on decline, rider cancel from MATCHED, or complete:
// SREM drivers:on_trip, SADD drivers:available. The driver re-enters drivers:geo on their next ping.
func (s *RedisStore) MarkDriverReleasedAvailable(ctx context.Context, driverID uuid.UUID) error {
	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	defer cancel()

	id := driverID.String()
	pipe := s.client.Pipeline()
	pipe.SRem(rctx, OnTripGuardKey, id)
	pipe.SAdd(rctx, AvailableGuardKey, id)
	if _, err := pipe.Exec(rctx); err != nil {
		return fmt.Errorf("%w: mark driver released available: %v", ErrRedisUnavailable, err)
	}
	return nil
}

// MarkDriverTimedOutOffline runs post-commit when an offer times out:
// SREM drivers:on_trip, SREM drivers:available, ZREM drivers:geo, ZREM drivers:seen.
func (s *RedisStore) MarkDriverTimedOutOffline(ctx context.Context, driverID uuid.UUID) error {
	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	defer cancel()

	id := driverID.String()
	pipe := s.client.Pipeline()
	pipe.SRem(rctx, OnTripGuardKey, id)
	pipe.SRem(rctx, AvailableGuardKey, id)
	pipe.ZRem(rctx, GeoKey, id)
	pipe.ZRem(rctx, SeenKey, id)
	if _, err := pipe.Exec(rctx); err != nil {
		return fmt.Errorf("%w: mark driver timed out offline: %v", ErrRedisUnavailable, err)
	}
	return nil
}

func isNoScriptErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOSCRIPT")
}

func toInt64(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case int:
		return int64(n), nil
	case string:
		return strconv.ParseInt(n, 10, 64)
	default:
		return 0, fmt.Errorf("expected integer, got %T (%v)", v, v)
	}
}
