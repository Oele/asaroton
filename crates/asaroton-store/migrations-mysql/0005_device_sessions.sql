-- Opaque Matrix identifiers can exceed an InnoDB index key. The digest selects
-- an index entry; reads, updates and revocations compare the full bytes too.
CREATE TABLE IF NOT EXISTS devices (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_pk BIGINT NOT NULL,
    device_id LONGBLOB NOT NULL,
    device_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(device_id, 256))) STORED,
    display_name LONGTEXT,
    created_ts BIGINT NOT NULL,
    last_seen_ts BIGINT,
    last_seen_ip LONGTEXT,
    last_seen_user_agent LONGTEXT,
    hidden BOOLEAN NOT NULL DEFAULT FALSE,
    oauth_client_id LONGTEXT,
    oauth_scope LONGTEXT,
    UNIQUE KEY device_identity (user_pk, device_hash),
    FOREIGN KEY (user_pk) REFERENCES users (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS refresh_tokens (
    token LONGBLOB NOT NULL,
    token_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(token, 256))) STORED,
    user_pk BIGINT NOT NULL,
    device_id LONGBLOB NOT NULL,
    device_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(device_id, 256))) STORED,
    created_ts BIGINT NOT NULL,
    expires_ts BIGINT,
    next_token LONGBLOB,
    oauth_client_id LONGTEXT,
    oauth_scope LONGTEXT,
    legacy_oauth BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE KEY refresh_identity (token_hash),
    KEY refresh_device (user_pk, device_hash),
    FOREIGN KEY (user_pk) REFERENCES users (id) ON DELETE CASCADE,
    CHECK ((oauth_client_id IS NULL) = (oauth_scope IS NULL)),
    CHECK (NOT legacy_oauth OR oauth_client_id IS NULL)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS access_tokens (
    token LONGBLOB NOT NULL,
    token_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(token, 256))) STORED,
    user_pk BIGINT NOT NULL,
    device_id LONGBLOB,
    device_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(device_id, 256))) STORED,
    created_ts BIGINT NOT NULL,
    expires_ts BIGINT,
    refresh_token LONGBLOB,
    refresh_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(refresh_token, 256))) STORED,
    puppets_user_id LONGBLOB,
    oauth_client_id LONGTEXT,
    oauth_scope LONGTEXT,
    legacy_oauth BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE KEY access_identity (token_hash),
    KEY access_device (user_pk, device_hash),
    KEY access_refresh (refresh_hash),
    FOREIGN KEY (user_pk) REFERENCES users (id) ON DELETE CASCADE,
    CHECK ((oauth_client_id IS NULL) = (oauth_scope IS NULL)),
    CHECK (NOT legacy_oauth OR oauth_client_id IS NULL)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
