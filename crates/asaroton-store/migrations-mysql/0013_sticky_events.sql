-- v12 did not accept sticky writes. Both projections use the original event
-- identity; removing an event or purging its room removes its projection.
CREATE TABLE IF NOT EXISTS sticky_events (
    event_pk BIGINT PRIMARY KEY,
    room_pk BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    KEY sticky_room_expiry (room_pk, expires_at),
    KEY sticky_expiry (expires_at),
    FOREIGN KEY (event_pk, room_pk) REFERENCES events (id, room_pk) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS soft_failed_sticky (
    event_pk BIGINT PRIMARY KEY,
    room_pk BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    KEY pending_sticky_room_expiry (room_pk, expires_at),
    KEY pending_sticky_expiry (expires_at),
    FOREIGN KEY (event_pk, room_pk) REFERENCES events (id, room_pk) ON DELETE CASCADE
) ENGINE=InnoDB;
