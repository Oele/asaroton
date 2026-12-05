-- Each live invitation has one redemption. Account creation deletes its digest on success.
CREATE TABLE registration_invitations (
    digest TEXT COLLATE "C" PRIMARY KEY CHECK (digest ~ '^[0-9a-f]{64}$'),
    expires_ts BIGINT NOT NULL
);
CREATE INDEX registration_invitations_expiry ON registration_invitations (expires_ts);
