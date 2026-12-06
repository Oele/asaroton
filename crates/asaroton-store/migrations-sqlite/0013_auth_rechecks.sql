-- The first delivery supplies the origin and retry schedule for a federation event.
CREATE TABLE events_awaiting_auth (
    event_id TEXT PRIMARY KEY,
    room_id TEXT NOT NULL,
    origin TEXT NOT NULL,
    first_ts INTEGER NOT NULL,
    next_try_ts INTEGER NOT NULL,
    tries INTEGER NOT NULL DEFAULT 0 CHECK (tries BETWEEN 0 AND 2147483647)
) STRICT, WITHOUT ROWID;
CREATE INDEX events_awaiting_auth_due ON events_awaiting_auth (next_try_ts);
CREATE INDEX events_awaiting_auth_room ON events_awaiting_auth (room_id, first_ts);
