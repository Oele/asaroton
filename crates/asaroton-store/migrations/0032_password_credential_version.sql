-- Password verification runs outside a database transaction. A session can be issued only
-- while the version read with the verified hash is still current.
ALTER TABLE users ADD COLUMN credential_version BIGINT NOT NULL DEFAULT 0;
