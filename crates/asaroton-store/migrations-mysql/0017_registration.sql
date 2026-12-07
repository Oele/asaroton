CREATE TABLE IF NOT EXISTS registration_invitations (
    digest VARBINARY(64) PRIMARY KEY,
    expires_ts BIGINT NOT NULL,
    CHECK (OCTET_LENGTH(digest)=64 AND UNHEX(digest) IS NOT NULL
           AND digest=CAST(LOWER(HEX(UNHEX(digest))) AS BINARY)),
    KEY invitation_expiry (expires_ts)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS registration_terms_acceptances (
    user_pk BIGINT PRIMARY KEY,
    version LONGTEXT NOT NULL CHECK (OCTET_LENGTH(version)>0),
    url LONGTEXT NOT NULL CHECK (OCTET_LENGTH(url)>0),
    accepted_ts BIGINT NOT NULL,
    FOREIGN KEY (user_pk) REFERENCES users (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;

-- Whether registration used a verified email persists after the mailbox is unlinked.
CREATE TABLE IF NOT EXISTS registration_email_signups (
    user_pk BIGINT PRIMARY KEY,
    FOREIGN KEY (user_pk) REFERENCES users (id) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS user_threepids (
    user_pk BIGINT NOT NULL,
    medium LONGBLOB NOT NULL,
    address LONGBLOB NOT NULL,
    medium_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(medium,256))) STORED,
    address_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(address,256))) STORED,
    validated_at BIGINT NOT NULL,
    added_at BIGINT NOT NULL,
    UNIQUE KEY threepid_identity (medium_hash,address_hash),
    KEY user_addresses (user_pk),
    FOREIGN KEY (user_pk) REFERENCES users (id) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS threepid_sessions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    sid LONGBLOB NOT NULL,
    sid_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(sid,256))) STORED,
    client_secret LONGBLOB NOT NULL,
    secret_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(client_secret,256))) STORED,
    medium LONGBLOB NOT NULL,
    medium_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(medium,256))) STORED,
    address LONGBLOB NOT NULL,
    address_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(address,256))) STORED,
    purpose VARBINARY(12) NOT NULL DEFAULT 'add' CHECK (purpose IN ('add','registration')),
    token_hash LONGBLOB NOT NULL,
    send_attempt BIGINT NOT NULL,
    next_link LONGTEXT,
    created_ts BIGINT NOT NULL,
    last_sent_ts BIGINT NOT NULL,
    expires_ts BIGINT NOT NULL,
    validated_at BIGINT,
    failures INT NOT NULL DEFAULT 0,
    UNIQUE KEY proof_identity (sid_hash),
    UNIQUE KEY proof_scope (secret_hash,medium_hash,address_hash,purpose)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;
