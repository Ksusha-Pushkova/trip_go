-- +goose Up
DROP INDEX IF EXISTS trips_stale_scanner_idx;

CREATE INDEX trips_stale_scanner_idx
    ON trips (COALESCE(last_position_at, started_at))
    WHERE status = 'active';

-- +goose Down
DROP INDEX IF EXISTS trips_stale_scanner_idx;

CREATE INDEX trips_stale_scanner_idx
    ON trips (last_position_at)
    WHERE status = 'active';