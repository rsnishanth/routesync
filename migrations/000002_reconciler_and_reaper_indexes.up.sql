-- Composite partial index matching reconciler ListAvailableBatch ordering:
--   WHERE availability_status = 'AVAILABLE' ORDER BY last_seen_at ASC NULLS FIRST, id ASC
DROP INDEX IF EXISTS idx_drivers_available;
CREATE INDEX idx_drivers_available
    ON drivers (last_seen_at ASC NULLS FIRST, id ASC)
    WHERE availability_status = 'AVAILABLE';

-- Partial index matching stale REQUESTED trip reaper ordering:
--   WHERE status = 'REQUESTED' AND updated_at <= NOW() - ... ORDER BY updated_at ASC
DROP INDEX IF EXISTS idx_trips_requested_reaper;
CREATE INDEX idx_trips_requested_reaper
    ON trips (updated_at ASC)
    WHERE status = 'REQUESTED';
