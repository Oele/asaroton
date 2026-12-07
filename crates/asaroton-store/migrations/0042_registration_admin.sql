-- Codes issued through the admin API can be retrieved by another administrator.
-- CLI-issued codes remain in the original one-way digest table.
CREATE TABLE IF NOT EXISTS admin_registration_tokens (
    digest TEXT COLLATE "C" PRIMARY KEY,
    token TEXT COLLATE "C" NOT NULL,
    uses_allowed BIGINT CHECK (uses_allowed >= 0),
    expiry_time BIGINT,
    completed BIGINT NOT NULL DEFAULT 0 CHECK (completed >= 0)
);

CREATE TABLE IF NOT EXISTS admin_registration_claims (
    session_hash TEXT COLLATE "C" PRIMARY KEY,
    digest TEXT COLLATE "C" NOT NULL,
    expires_ts BIGINT NOT NULL,
    FOREIGN KEY (digest) REFERENCES admin_registration_tokens(digest) ON DELETE CASCADE
);

CREATE INDEX registration_claim_token ON admin_registration_claims (digest, expires_ts);
