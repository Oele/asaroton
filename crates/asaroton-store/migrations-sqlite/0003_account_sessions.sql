CREATE TABLE access_tokens (
    token TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    device_id TEXT,
    created_ts INTEGER NOT NULL,
    expires_ts INTEGER,
    last_used_ts INTEGER,
    refresh_token TEXT,
    puppets_user_id TEXT,
    oauth_client_id TEXT,
    oauth_scope TEXT,
    legacy_oauth INTEGER NOT NULL DEFAULT 0 CHECK (legacy_oauth IN (0, 1)),
    CHECK ((oauth_client_id IS NULL) = (oauth_scope IS NULL)),
    CHECK (NOT legacy_oauth OR oauth_client_id IS NULL)
) STRICT, WITHOUT ROWID;
CREATE INDEX access_tokens_device_idx ON access_tokens (user_id, device_id);
CREATE INDEX access_tokens_refresh_idx ON access_tokens (refresh_token) WHERE refresh_token IS NOT NULL;

CREATE TABLE refresh_tokens (
    token TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    created_ts INTEGER NOT NULL,
    expires_ts INTEGER,
    next_token TEXT,
    oauth_client_id TEXT,
    oauth_scope TEXT,
    legacy_oauth INTEGER NOT NULL DEFAULT 0 CHECK (legacy_oauth IN (0, 1)),
    CHECK ((oauth_client_id IS NULL) = (oauth_scope IS NULL)),
    CHECK (NOT legacy_oauth OR oauth_client_id IS NULL)
) STRICT, WITHOUT ROWID;
CREATE INDEX refresh_tokens_device_idx ON refresh_tokens (user_id, device_id);
CREATE INDEX refresh_tokens_next_idx ON refresh_tokens (next_token) WHERE next_token IS NOT NULL;
