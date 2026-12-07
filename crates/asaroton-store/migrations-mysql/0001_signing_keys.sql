-- MySQL commits DDL implicitly. Each statement must be safe to repeat after
-- any preceding statement committed, including when a key is already in use.
CREATE TABLE IF NOT EXISTS asaroton_signing_lock (
    singleton TINYINT PRIMARY KEY CHECK (singleton = 1)
) ENGINE=InnoDB;

INSERT INTO asaroton_signing_lock (singleton) VALUES (1)
ON DUPLICATE KEY UPDATE singleton = 1;

CREATE TABLE IF NOT EXISTS server_signing_keys (
    key_id VARBINARY(2048) PRIMARY KEY,
    seed_b64 LONGTEXT NOT NULL,
    created_ts BIGINT NOT NULL,
    expired_ts BIGINT
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS remote_server_keys (
    server_name VARBINARY(255) NOT NULL,
    key_id VARBINARY(2048) NOT NULL,
    verify_key_b64 LONGTEXT NOT NULL,
    valid_until_ts BIGINT NOT NULL,
    expired_ts BIGINT,
    fetched_ts BIGINT NOT NULL,
    fetched_from VARBINARY(255) NOT NULL,
    key_json LONGTEXT NOT NULL,
    PRIMARY KEY (server_name, key_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
