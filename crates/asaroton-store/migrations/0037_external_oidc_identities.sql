CREATE TABLE external_oidc_identities (
    issuer TEXT COLLATE "C" NOT NULL,
    subject TEXT COLLATE "C" NOT NULL,
    user_id TEXT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    PRIMARY KEY (issuer, subject)
);
CREATE INDEX external_oidc_identities_user ON external_oidc_identities (user_id);

-- Includes account deactivation by the offline importer as well as the running server.
CREATE FUNCTION remove_deactivated_oidc_identities() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM external_oidc_identities WHERE user_id = NEW.user_id;
    RETURN NULL;
END;
$$;
CREATE TRIGGER external_oidc_deactivation AFTER UPDATE OF is_deactivated ON users
    FOR EACH ROW WHEN (NEW.is_deactivated AND NOT OLD.is_deactivated)
    EXECUTE FUNCTION remove_deactivated_oidc_identities();
