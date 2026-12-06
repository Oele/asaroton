CREATE TABLE registration_invitations (
    digest TEXT PRIMARY KEY CHECK (
        length(CAST(digest AS BLOB)) = 64 AND length(digest) = 64
        AND digest NOT GLOB '*[^0-9a-f]*'
    ),
    expires_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX registration_invitations_expiry ON registration_invitations (expires_ts);

CREATE TABLE registration_terms_acceptances (
    user_id TEXT PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
    version TEXT NOT NULL CHECK (version <> ''),
    url TEXT NOT NULL CHECK (url <> ''),
    accepted_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE user_threepids (
    user_id TEXT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    medium TEXT NOT NULL,
    address TEXT NOT NULL,
    validated_at INTEGER NOT NULL,
    added_at INTEGER NOT NULL,
    PRIMARY KEY (medium, address)
) STRICT, WITHOUT ROWID;
CREATE INDEX user_threepids_user_idx ON user_threepids (user_id);

CREATE TABLE threepid_sessions (
    sid TEXT PRIMARY KEY,
    client_secret TEXT NOT NULL,
    medium TEXT NOT NULL,
    address TEXT NOT NULL,
    token_hash TEXT NOT NULL,
    send_attempt INTEGER NOT NULL,
    next_link TEXT,
    created_ts INTEGER NOT NULL,
    last_sent_ts INTEGER NOT NULL,
    expires_ts INTEGER NOT NULL,
    validated_at INTEGER,
    failures INTEGER NOT NULL DEFAULT 0,
    purpose TEXT NOT NULL DEFAULT 'add' CHECK (purpose IN ('add', 'registration')),
    UNIQUE (client_secret, medium, address, purpose)
) STRICT, WITHOUT ROWID;
