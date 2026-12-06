-- Sync positions stay allocated when rows are removed. Live and historical
-- event counters are already stored separately in event_stream_positions.
CREATE TABLE sync_stream_positions (
    name TEXT PRIMARY KEY,
    position INTEGER NOT NULL CHECK (position >= 0)
) STRICT, WITHOUT ROWID;
INSERT INTO sync_stream_positions (name, position) VALUES
    ('account_data', 0), ('receipts', 0), ('to_device', 0), ('device_lists', 0),
    ('thread_subscriptions', 0), ('profile_updates', 0);

CREATE TABLE account_data (
    user_id TEXT NOT NULL,
    room_id TEXT NOT NULL DEFAULT '', -- empty for global account data
    data_type TEXT NOT NULL,
    content TEXT NOT NULL CHECK (json_valid(content)),
    stream_id INTEGER NOT NULL,
    PRIMARY KEY (user_id, room_id, data_type)
) STRICT, WITHOUT ROWID;
CREATE INDEX account_data_user_stream_idx ON account_data (user_id, stream_id);
CREATE INDEX account_data_stream_id_idx ON account_data (stream_id);

CREATE TABLE push_rules (
    user_id TEXT PRIMARY KEY,
    ruleset TEXT NOT NULL CHECK (json_valid(ruleset)),
    stream_id INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX push_rules_stream_id_idx ON push_rules (stream_id);

CREATE TABLE filters (
    user_id TEXT NOT NULL,
    filter_id INTEGER NOT NULL,
    filter_json TEXT NOT NULL CHECK (json_valid(filter_json)),
    PRIMARY KEY (user_id, filter_id)
) STRICT, WITHOUT ROWID;
