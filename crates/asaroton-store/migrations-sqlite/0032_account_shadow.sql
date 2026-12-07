CREATE TABLE IF NOT EXISTS admin_shadow_bans (
    user_id TEXT PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE
);
