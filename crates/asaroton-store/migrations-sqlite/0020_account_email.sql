CREATE TABLE account_email_proofs (
    digest TEXT PRIMARY KEY,
    purpose TEXT NOT NULL CHECK (purpose IN ('verify', 'reset')),
    user_id TEXT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    address TEXT NOT NULL,
    credential_version INTEGER NOT NULL,
    expires_ts INTEGER NOT NULL,
    claimed INTEGER NOT NULL DEFAULT 0 CHECK (claimed IN (0, 1) AND (NOT claimed OR purpose = 'reset')),
    UNIQUE (user_id, address, purpose)
) STRICT, WITHOUT ROWID;
CREATE UNIQUE INDEX account_email_reset_user ON account_email_proofs (user_id) WHERE purpose = 'reset';
CREATE INDEX account_email_proofs_address ON account_email_proofs (address);
CREATE INDEX account_email_proofs_expiry ON account_email_proofs (expires_ts);

-- API and offline writers invalidate proofs in the transaction that changes the
-- credential or mailbox. Rebinding a removed address cannot revive an earlier proof.
CREATE TRIGGER email_credential_change AFTER UPDATE OF credential_version ON users
WHEN OLD.credential_version <> NEW.credential_version
BEGIN
    DELETE FROM account_email_proofs WHERE user_id = NEW.user_id;
END;
CREATE TRIGGER email_address_attached AFTER INSERT ON user_threepids
WHEN NEW.medium = 'email'
BEGIN
    DELETE FROM account_email_proofs WHERE address = NEW.address AND purpose = 'verify';
END;
CREATE TRIGGER email_address_removed AFTER DELETE ON user_threepids
WHEN OLD.medium = 'email'
BEGIN
    DELETE FROM account_email_proofs WHERE address = OLD.address
        AND (purpose = 'verify' OR user_id = OLD.user_id);
END;

-- Reset removes all notification destinations and per-device keys for the account.
CREATE TABLE pushers (
    user_id TEXT NOT NULL,
    app_id TEXT NOT NULL,
    pushkey TEXT NOT NULL,
    kind TEXT NOT NULL,
    app_display_name TEXT NOT NULL,
    device_display_name TEXT NOT NULL,
    profile_tag TEXT,
    lang TEXT NOT NULL,
    data TEXT NOT NULL CHECK (json_valid(data)),
    created_ts INTEGER NOT NULL,
    last_stream_ordering INTEGER NOT NULL DEFAULT 0,
    access_token TEXT,
    PRIMARY KEY (user_id, app_id, pushkey)
) STRICT, WITHOUT ROWID;
CREATE TABLE device_keys (
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    key_json TEXT NOT NULL CHECK (json_valid(key_json)),
    updated_ts INTEGER NOT NULL,
    PRIMARY KEY (user_id, device_id)
) STRICT, WITHOUT ROWID;
