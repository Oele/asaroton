-- Federation can cache a key or signature without a local account, device or
-- target key. Digests index protocol identifiers; writes verify the full bytes.
CREATE TABLE IF NOT EXISTS device_keys (
    user_id LONGBLOB NOT NULL,
    device_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    device_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(device_id,256))) STORED,
    key_json LONGTEXT NOT NULL,
    updated_ts BIGINT NOT NULL,
    UNIQUE KEY device_key_identity (user_hash,device_hash)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS cross_signing_keys (
    user_id LONGBLOB NOT NULL,
    key_type LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    type_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(key_type,256))) STORED,
    key_json LONGTEXT NOT NULL,
    updated_ts BIGINT NOT NULL,
    UNIQUE KEY cross_signing_identity (user_hash,type_hash)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

CREATE TABLE IF NOT EXISTS key_signatures (
    target_user_id LONGBLOB NOT NULL,
    target_key_id LONGBLOB NOT NULL,
    signing_user_id LONGBLOB NOT NULL,
    signing_key_id LONGBLOB NOT NULL,
    target_user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(target_user_id,256))) STORED,
    target_key_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(target_key_id,256))) STORED,
    signing_user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(signing_user_id,256))) STORED,
    signing_key_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(signing_key_id,256))) STORED,
    signature LONGTEXT NOT NULL,
    UNIQUE KEY signature_identity (target_user_hash,target_key_hash,signing_user_hash,signing_key_hash)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
