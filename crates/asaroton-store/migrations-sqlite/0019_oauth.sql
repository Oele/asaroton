CREATE TABLE lithostroton_store (
    kind TEXT NOT NULL,
    key TEXT NOT NULL,
    value BLOB NOT NULL,
    expires_at REAL,
    PRIMARY KEY (kind, key)
) STRICT, WITHOUT ROWID;
CREATE INDEX lithostroton_store_expires_idx ON lithostroton_store (expires_at)
    WHERE expires_at IS NOT NULL;
