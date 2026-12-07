CREATE TABLE admin_account_rates (
    user_id TEXT PRIMARY KEY,
    messages_per_second BIGINT NOT NULL CHECK (messages_per_second >= 0),
    burst_count BIGINT NOT NULL CHECK (burst_count >= 0)
);
