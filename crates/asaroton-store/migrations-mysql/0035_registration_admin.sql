-- Codes issued through the admin API can be retrieved by another administrator.
-- CLI-issued codes remain in the original one-way digest table.
CREATE TABLE IF NOT EXISTS admin_registration_tokens (
    digest VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    uses_allowed BIGINT CHECK (uses_allowed >= 0),
    expiry_time BIGINT,
    completed BIGINT NOT NULL DEFAULT 0 CHECK (completed >= 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS admin_registration_claims (
    session_hash VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    digest VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    expires_ts BIGINT NOT NULL,
    INDEX registration_claim_token (digest, expires_ts),
    FOREIGN KEY (digest) REFERENCES admin_registration_tokens(digest) ON DELETE CASCADE
) ENGINE=InnoDB;
