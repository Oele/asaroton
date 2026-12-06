CREATE TABLE external_oidc_identities (
    issuer TEXT NOT NULL,
    subject TEXT NOT NULL,
    user_id TEXT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    PRIMARY KEY (issuer, subject)
) STRICT, WITHOUT ROWID;
CREATE INDEX external_oidc_identities_user ON external_oidc_identities (user_id);

CREATE TRIGGER external_oidc_deactivation AFTER UPDATE OF is_deactivated ON users
WHEN NEW.is_deactivated AND NOT OLD.is_deactivated
BEGIN
    DELETE FROM external_oidc_identities WHERE user_id = NEW.user_id;
END;
