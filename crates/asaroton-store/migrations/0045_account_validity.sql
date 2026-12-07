-- A missing limit leaves the ordinary account lifetime unchanged.
CREATE TABLE IF NOT EXISTS admin_account_validity (
    user_id TEXT PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
    deadline BIGINT NOT NULL
);
