-- An account that is given back can be erased again. Each erasure has its row: it is about what
-- the account sent before it, and about who joined a room after it.
ALTER TABLE erased_users RENAME TO first_erasures;
CREATE TABLE erased_users (
    user_id TEXT NOT NULL,
    erased_at INTEGER NOT NULL,
    erased_ts INTEGER NOT NULL,
    PRIMARY KEY (user_id, erased_at)
) STRICT, WITHOUT ROWID;
INSERT INTO erased_users (user_id, erased_at, erased_ts)
    SELECT user_id, erased_at, erased_ts FROM first_erasures;
DROP TABLE first_erasures;
