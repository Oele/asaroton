-- Only accounts selected for renewal reminders receive a row.
CREATE TABLE IF NOT EXISTS account_renewals (
    user_id TEXT PRIMARY KEY,
    sent_for BIGINT,
    retry_after BIGINT NOT NULL DEFAULT 0,
    token_digest TEXT UNIQUE,
    recipient TEXT,
    address_added BIGINT,
    token_deadline BIGINT,
    token_expires BIGINT,
    FOREIGN KEY (user_id) REFERENCES admin_account_validity(user_id) ON DELETE CASCADE
);
