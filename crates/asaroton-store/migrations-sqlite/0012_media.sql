-- Media bytes live in the data directory. A reservation has no upload time yet.
CREATE TABLE media (
    server_name TEXT NOT NULL,
    media_id TEXT NOT NULL,
    user_id TEXT,
    content_type TEXT,
    size INTEGER,
    upload_name TEXT,
    sha256 TEXT,
    created_ts INTEGER NOT NULL,
    uploaded_ts INTEGER,
    quarantined INTEGER NOT NULL DEFAULT 0 CHECK (quarantined IN (0, 1)),
    PRIMARY KEY (server_name, media_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX media_oldest_idx ON media (created_ts, server_name, media_id)
    WHERE uploaded_ts IS NOT NULL AND NOT quarantined;

CREATE TABLE media_thumbnails (
    server_name TEXT NOT NULL,
    media_id TEXT NOT NULL,
    width INTEGER NOT NULL,
    height INTEGER NOT NULL,
    method TEXT NOT NULL,
    content_type TEXT NOT NULL,
    size INTEGER NOT NULL,
    PRIMARY KEY (server_name, media_id, width, height, method)
) STRICT, WITHOUT ROWID;

-- Installations first record the legacy-media cutoff when the feature is frozen.
CREATE TABLE server_settings (
    name TEXT PRIMARY KEY,
    value TEXT NOT NULL
) STRICT, WITHOUT ROWID;
