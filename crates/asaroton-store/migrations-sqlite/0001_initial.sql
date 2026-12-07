-- SQLite storage pilot: local accounts, room events and Olm key claims.
-- Matrix identifiers use SQLite's default BINARY collation.
CREATE TABLE users (
    user_id TEXT PRIMARY KEY,
    password_hash TEXT,
    display_name TEXT,
    avatar_url TEXT,
    is_admin INTEGER NOT NULL DEFAULT 0 CHECK (is_admin IN (0, 1)),
    is_guest INTEGER NOT NULL DEFAULT 0 CHECK (is_guest IN (0, 1)),
    is_deactivated INTEGER NOT NULL DEFAULT 0 CHECK (is_deactivated IN (0, 1)),
    appservice_id TEXT,
    created_ts INTEGER NOT NULL,
    profile_fields TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(profile_fields)),
    is_locked INTEGER NOT NULL DEFAULT 0 CHECK (is_locked IN (0, 1)),
    is_suspended INTEGER NOT NULL DEFAULT 0 CHECK (is_suspended IN (0, 1)),
    credential_version INTEGER NOT NULL DEFAULT 0,
    email_signup INTEGER NOT NULL DEFAULT 0 CHECK (email_signup IN (0, 1))
) STRICT, WITHOUT ROWID;

CREATE TABLE devices (
    user_id TEXT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    display_name TEXT,
    created_ts INTEGER NOT NULL,
    last_seen_ts INTEGER,
    last_seen_ip TEXT,
    last_seen_user_agent TEXT,
    hidden INTEGER NOT NULL DEFAULT 0 CHECK (hidden IN (0, 1)),
    oauth_client_id TEXT,
    oauth_scope TEXT,
    PRIMARY KEY (user_id, device_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE rooms (
    room_id TEXT PRIMARY KEY,
    room_version TEXT NOT NULL,
    creator TEXT,
    is_public INTEGER NOT NULL DEFAULT 0 CHECK (is_public IN (0, 1)),
    has_auth_chain_index INTEGER NOT NULL DEFAULT 1 CHECK (has_auth_chain_index IN (0, 1)),
    created_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

-- Writers advance the appropriate bound in the event transaction. Keeping
-- both bounds independently of events prevents reuse after a room is deleted.
CREATE TABLE event_stream_positions (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    live INTEGER NOT NULL CHECK (live >= 0),
    backfill INTEGER NOT NULL CHECK (backfill <= 0)
) STRICT, WITHOUT ROWID;
INSERT INTO event_stream_positions (singleton, live, backfill) VALUES (1, 0, 0);

CREATE TABLE events (
    stream_ordering INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    room_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    state_key TEXT,
    sender TEXT NOT NULL,
    origin_server_ts INTEGER NOT NULL,
    depth INTEGER NOT NULL,
    json TEXT NOT NULL,        -- exact federation JSON, including its signatures
    original_json TEXT,        -- before redaction
    state_group INTEGER,
    rejected INTEGER NOT NULL DEFAULT 0 CHECK (rejected IN (0, 1)),
    soft_failed INTEGER NOT NULL DEFAULT 0 CHECK (soft_failed IN (0, 1)),
    outlier INTEGER NOT NULL DEFAULT 0 CHECK (outlier IN (0, 1)),
    received_ts INTEGER NOT NULL,
    topo INTEGER
) STRICT, WITHOUT ROWID;
CREATE INDEX events_room_stream_idx ON events (room_id, stream_ordering);
CREATE INDEX events_room_topo_idx ON events (room_id, COALESCE(topo, depth), stream_ordering);
CREATE INDEX events_room_type_idx ON events (room_id, event_type) WHERE state_key IS NOT NULL;
CREATE INDEX events_sender_idx ON events (sender);

-- References can arrive before their targets during federation and backfill.
CREATE TABLE event_edges (
    event_id TEXT NOT NULL,
    prev_event_id TEXT NOT NULL,
    PRIMARY KEY (event_id, prev_event_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX event_edges_prev_idx ON event_edges (prev_event_id);

CREATE TABLE event_auth (
    event_id TEXT NOT NULL,
    auth_event_id TEXT NOT NULL,
    PRIMARY KEY (event_id, auth_event_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX event_auth_auth_idx ON event_auth (auth_event_id);

CREATE TABLE forward_extremities (
    room_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    PRIMARY KEY (room_id, event_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE missing_events (
    room_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    referenced_by TEXT NOT NULL,
    PRIMARY KEY (room_id, event_id, referenced_by)
) STRICT, WITHOUT ROWID;

CREATE TABLE state_groups (
    id INTEGER PRIMARY KEY,
    room_id TEXT NOT NULL,
    prev_group INTEGER REFERENCES state_groups(id)
) STRICT;
CREATE INDEX state_groups_room_idx ON state_groups (room_id);

CREATE TABLE state_groups_state (
    state_group INTEGER NOT NULL REFERENCES state_groups(id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    state_key TEXT NOT NULL,
    event_id TEXT NOT NULL,
    PRIMARY KEY (state_group, event_type, state_key)
) STRICT, WITHOUT ROWID;

CREATE TABLE current_state_events (
    room_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    state_key TEXT NOT NULL,
    event_id TEXT NOT NULL,
    membership TEXT,
    PRIMARY KEY (room_id, event_type, state_key)
) STRICT, WITHOUT ROWID;
CREATE INDEX current_state_member_idx ON current_state_events (state_key, membership)
    WHERE event_type = 'm.room.member';

CREATE TABLE room_memberships (
    room_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    membership TEXT NOT NULL,
    event_id TEXT NOT NULL,
    sender TEXT NOT NULL,
    display_name TEXT,
    avatar_url TEXT,
    stream_ordering INTEGER NOT NULL,
    forgotten INTEGER NOT NULL DEFAULT 0 CHECK (forgotten IN (0, 1)),
    PRIMARY KEY (room_id, user_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX room_memberships_user_idx ON room_memberships (user_id, membership);

CREATE TABLE event_txn_ids (
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL DEFAULT '',
    txn_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    created_ts INTEGER NOT NULL,
    PRIMARY KEY (user_id, device_id, txn_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE one_time_keys (
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    algorithm TEXT NOT NULL,
    key_id TEXT NOT NULL,
    key_json TEXT NOT NULL CHECK (json_valid(key_json)),
    created_ts INTEGER NOT NULL,
    PRIMARY KEY (user_id, device_id, algorithm, key_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX one_time_keys_claim_idx ON one_time_keys (user_id, device_id, algorithm, created_ts, key_id);

CREATE TABLE fallback_keys (
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    algorithm TEXT NOT NULL,
    key_id TEXT NOT NULL,
    key_json TEXT NOT NULL CHECK (json_valid(key_json)),
    used INTEGER NOT NULL DEFAULT 0 CHECK (used IN (0, 1)),
    PRIMARY KEY (user_id, device_id, algorithm)
) STRICT, WITHOUT ROWID;
