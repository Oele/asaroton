CREATE TABLE IF NOT EXISTS admin_account_rates (
    user_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PRIMARY KEY,
    messages_per_second BIGINT NOT NULL CHECK (messages_per_second >= 0),
    burst_count BIGINT NOT NULL CHECK (burst_count >= 0)
) ENGINE=InnoDB;
