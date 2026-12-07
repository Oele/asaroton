CREATE TABLE room_aliases (
    alias TEXT PRIMARY KEY,
    room_id TEXT NOT NULL,
    creator TEXT,
    created_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX room_aliases_room_idx ON room_aliases (room_id, created_ts, alias);
