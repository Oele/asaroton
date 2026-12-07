CREATE TABLE IF NOT EXISTS admin_account_types (
    user_pk BIGINT PRIMARY KEY,
    kind VARCHAR(16) NOT NULL CHECK (kind IN ('support', 'bot')),
    FOREIGN KEY(user_pk) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB;
