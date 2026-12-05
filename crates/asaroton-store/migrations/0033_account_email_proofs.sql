-- Only the digest of a mailed code is kept. Each verification replaces the one for
-- the same account and address; each reset replaces the previous reset for the account.
CREATE TABLE account_email_proofs (
    digest TEXT PRIMARY KEY,
    purpose TEXT NOT NULL CHECK (purpose IN ('verify', 'reset')),
    user_id TEXT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    address TEXT NOT NULL,
    credential_version BIGINT NOT NULL,
    expires_ts BIGINT NOT NULL,
    claimed BOOLEAN NOT NULL DEFAULT FALSE CHECK (NOT claimed OR purpose = 'reset'),
    UNIQUE (user_id, address, purpose)
);
CREATE UNIQUE INDEX account_email_reset_user ON account_email_proofs (user_id) WHERE purpose = 'reset';
CREATE INDEX account_email_proofs_address ON account_email_proofs (address);
CREATE INDEX account_email_proofs_expiry ON account_email_proofs (expires_ts);

-- The classic and OAuth APIs and offline imports share these tables. Revocations belong
-- in the same transaction as the change, including when an address is removed and readded.
CREATE FUNCTION invalidate_email_credentials() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM account_email_proofs WHERE user_id = NEW.user_id;
    RETURN NULL;
END;
$$;
CREATE TRIGGER email_credential_change AFTER UPDATE OF credential_version ON users
    FOR EACH ROW WHEN (OLD.credential_version <> NEW.credential_version)
    EXECUTE FUNCTION invalidate_email_credentials();

CREATE FUNCTION invalidate_email_ownership() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        DELETE FROM account_email_proofs WHERE address = NEW.address AND purpose = 'verify';
    ELSE
        DELETE FROM account_email_proofs WHERE address = OLD.address
            AND (purpose = 'verify' OR user_id = OLD.user_id);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER email_address_attached AFTER INSERT ON user_threepids
    FOR EACH ROW WHEN (NEW.medium = 'email') EXECUTE FUNCTION invalidate_email_ownership();
CREATE TRIGGER email_address_removed AFTER DELETE ON user_threepids
    FOR EACH ROW WHEN (OLD.medium = 'email') EXECUTE FUNCTION invalidate_email_ownership();
