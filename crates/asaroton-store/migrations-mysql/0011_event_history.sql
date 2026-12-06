-- Reservations survive restarts, including gaps not claimed by an event yet.
CREATE TABLE IF NOT EXISTS event_backfill_position (
    singleton TINYINT PRIMARY KEY CHECK (singleton=1),
    position BIGINT NOT NULL CHECK (position<=0)
) ENGINE=InnoDB;

INSERT INTO event_backfill_position (singleton, position)
SELECT 1, LEAST(0, COALESCE(MIN(stream_ordering),0)) FROM events
ON DUPLICATE KEY UPDATE singleton=event_backfill_position.singleton;
