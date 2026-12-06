-- Unexpired sticky timeline events, and soft-failed ones awaiting a new state check.
CREATE TABLE sticky_events (
    event_id TEXT PRIMARY KEY REFERENCES events(event_id) ON DELETE CASCADE,
    room_id TEXT NOT NULL,
    sender TEXT NOT NULL,
    stream_ordering INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX sticky_events_room_idx ON sticky_events (room_id, stream_ordering);
CREATE INDEX sticky_events_sender_idx ON sticky_events (room_id, sender, stream_ordering);
CREATE INDEX sticky_events_expiry_idx ON sticky_events (expires_at);

CREATE TABLE soft_failed_sticky (
    event_id TEXT PRIMARY KEY REFERENCES events(event_id) ON DELETE CASCADE,
    room_id TEXT NOT NULL,
    expires_at INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX soft_failed_sticky_room_idx ON soft_failed_sticky (room_id, expires_at);
CREATE INDEX soft_failed_sticky_expiry_idx ON soft_failed_sticky (expires_at);
