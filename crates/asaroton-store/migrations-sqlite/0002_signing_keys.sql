CREATE TABLE server_signing_keys (
    key_id TEXT PRIMARY KEY,
    seed_b64 TEXT NOT NULL,
    created_ts INTEGER NOT NULL,
    expired_ts INTEGER
) STRICT, WITHOUT ROWID;

CREATE TABLE remote_server_keys (
    server_name TEXT NOT NULL,
    key_id TEXT NOT NULL,
    verify_key_b64 TEXT NOT NULL,
    valid_until_ts INTEGER NOT NULL,
    expired_ts INTEGER,
    fetched_ts INTEGER NOT NULL,
    fetched_from TEXT NOT NULL,
    key_json TEXT NOT NULL,
    PRIMARY KEY (server_name, key_id)
) STRICT, WITHOUT ROWID;
