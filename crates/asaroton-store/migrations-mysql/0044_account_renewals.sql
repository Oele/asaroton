-- Only accounts selected for renewal reminders receive a row.
CREATE TABLE IF NOT EXISTS account_renewals (
    user_pk BIGINT PRIMARY KEY,
    sent_for BIGINT,
    retry_after BIGINT NOT NULL DEFAULT 0,
    token_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin UNIQUE,
    recipient LONGBLOB,
    address_added BIGINT,
    token_deadline BIGINT,
    token_expires BIGINT,
    FOREIGN KEY (user_pk) REFERENCES admin_account_validity(user_pk) ON DELETE CASCADE
) ENGINE=InnoDB;
