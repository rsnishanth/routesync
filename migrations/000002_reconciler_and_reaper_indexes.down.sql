DROP INDEX IF EXISTS idx_drivers_available;
CREATE INDEX idx_drivers_available
    ON drivers (id)
    WHERE availability_status = 'AVAILABLE';

DROP INDEX IF EXISTS idx_trips_requested_reaper;
CREATE INDEX idx_trips_requested_reaper
    ON trips (requested_at)
    WHERE status = 'REQUESTED';
