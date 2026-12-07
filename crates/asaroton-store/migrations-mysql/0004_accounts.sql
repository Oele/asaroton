-- Keep login identities byte-exact at any supported Matrix ID length. The
-- surrogate is stable across changes to credentials, account state and profile.
CREATE TABLE IF NOT EXISTS users (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id, 256))) STORED,
    password_hash LONGTEXT,
    credential_version BIGINT NOT NULL DEFAULT 0,
    display_name LONGTEXT,
    avatar_url LONGTEXT,
    profile_fields LONGTEXT NOT NULL DEFAULT ('{}') CHECK (JSON_VALID(profile_fields)),
    is_admin BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_admin IN (0,1)),
    is_guest BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_guest IN (0,1)),
    is_deactivated BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_deactivated IN (0,1)),
    is_locked BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_locked IN (0,1)),
    is_suspended BOOLEAN NOT NULL DEFAULT FALSE CHECK (is_suspended IN (0,1)),
    appservice_id LONGTEXT,
    created_ts BIGINT NOT NULL,
    UNIQUE KEY users_identity (user_hash)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
