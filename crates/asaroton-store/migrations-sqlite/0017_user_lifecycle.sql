CREATE TABLE profile_updates (
    user_id TEXT NOT NULL,
    field_id TEXT NOT NULL,
    stream_id INTEGER NOT NULL,
    PRIMARY KEY (user_id, field_id)
) STRICT, WITHOUT ROWID;
CREATE UNIQUE INDEX profile_updates_stream_idx ON profile_updates (stream_id);

CREATE TABLE erased_users (
    user_id TEXT PRIMARY KEY,
    erased_at INTEGER NOT NULL,
    erased_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
