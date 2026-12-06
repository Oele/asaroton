CREATE TABLE delayed_events (
    delay_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    device_id TEXT,
    room_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    state_key TEXT,
    content TEXT NOT NULL CHECK (json_valid(content)),
    delay_ms INTEGER NOT NULL,
    running_since INTEGER NOT NULL,
    txn_id TEXT,
    created_ts INTEGER NOT NULL,
    finalised_ts INTEGER,
    finalised_event_id TEXT,
    finalised_error TEXT CHECK (finalised_error IS NULL OR json_valid(finalised_error)),
    sticky_marker TEXT,
    sticky_duration_ms INTEGER,
    -- SQLite promotes overflowing sums to REAL. A pending deadline must fit in a Matrix timestamp.
    CHECK (finalised_ts IS NOT NULL OR typeof(running_since + delay_ms) = 'integer')
) STRICT, WITHOUT ROWID;

CREATE INDEX delayed_events_user_idx ON delayed_events (user_id, created_ts) WHERE finalised_ts IS NULL;
CREATE INDEX delayed_events_due_idx ON delayed_events (running_since + delay_ms, created_ts) WHERE finalised_ts IS NULL;
CREATE INDEX delayed_events_state_idx ON delayed_events (room_id, event_type, state_key)
    WHERE state_key IS NOT NULL AND finalised_ts IS NULL;
CREATE UNIQUE INDEX delayed_events_txn_idx ON delayed_events (user_id, COALESCE(device_id, ''), txn_id)
    WHERE txn_id IS NOT NULL;
CREATE INDEX delayed_events_finalised_idx ON delayed_events (user_id, finalised_ts DESC) WHERE finalised_ts IS NOT NULL;

-- A sender's unsigned.delay_id survives pruning of the delayed event itself.
CREATE TABLE event_delay_ids (
    event_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    delay_id TEXT NOT NULL
) STRICT, WITHOUT ROWID;
