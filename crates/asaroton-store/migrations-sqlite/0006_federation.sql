-- An ACK may arrive after an ephemeral update was superseded or the queue emptied.
-- AUTOINCREMENT keeps a later item's ID distinct even then.
CREATE TABLE federation_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    destination TEXT NOT NULL,
    kind TEXT NOT NULL,
    event_id TEXT,
    edu_json TEXT CHECK (edu_json IS NULL OR json_valid(edu_json)),
    replacement_key TEXT,
    created_ts INTEGER NOT NULL,
    CHECK ((kind = 'pdu' AND event_id IS NOT NULL AND edu_json IS NULL AND replacement_key IS NULL)
        OR (kind = 'edu' AND event_id IS NULL AND edu_json IS NOT NULL))
) STRICT;
CREATE INDEX federation_outbox_destination_idx ON federation_outbox (destination, kind, id);
CREATE UNIQUE INDEX federation_outbox_replacement_idx ON federation_outbox (destination, replacement_key)
    WHERE replacement_key IS NOT NULL;

CREATE TABLE federation_destinations (
    destination TEXT PRIMARY KEY,
    failure_ts INTEGER,
    retry_last_ts INTEGER,
    retry_interval_ms INTEGER NOT NULL,
    last_successful_ts INTEGER,
    last_failure TEXT
) STRICT, WITHOUT ROWID;

CREATE TABLE federation_received_transactions (
    origin TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    response TEXT NOT NULL CHECK (json_valid(response)),
    received_ts INTEGER NOT NULL,
    PRIMARY KEY (origin, transaction_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX federation_received_time_idx ON federation_received_transactions (received_ts);

CREATE TABLE federation_server_discovery (
    server_name TEXT PRIMARY KEY,
    host TEXT NOT NULL,
    port INTEGER NOT NULL CHECK (port BETWEEN 0 AND 65535),
    host_header TEXT NOT NULL,
    tls_name TEXT NOT NULL,
    expires_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE invite_state (
    room_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (json_type(state) = 'array'),
    PRIMARY KEY (room_id, user_id)
) STRICT, WITHOUT ROWID;
