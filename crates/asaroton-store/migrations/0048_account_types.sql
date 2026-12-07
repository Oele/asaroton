CREATE TABLE IF NOT EXISTS admin_account_types (
    user_id TEXT PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('support', 'bot'))
);
