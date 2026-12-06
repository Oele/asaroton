-- Only the issuer/subject pair identifies an upstream account. Hashes keep
-- the index bounded; the store compares both original byte strings as well.
CREATE TABLE IF NOT EXISTS external_oidc_identities (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    issuer LONGBLOB NOT NULL,
    subject LONGBLOB NOT NULL,
    issuer_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(issuer,256))) STORED,
    subject_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(subject,256))) STORED,
    user_pk BIGINT NOT NULL,
    UNIQUE KEY oidc_identity (issuer_hash,subject_hash),
    KEY oidc_user (user_pk),
    FOREIGN KEY (user_pk) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- This also covers offline account deactivation. A temporary lock, a password
-- change, or a change to the user's profile retains the existing association.
-- standalone trigger
CREATE TRIGGER IF NOT EXISTS external_oidc_deactivation AFTER UPDATE ON users FOR EACH ROW
    DELETE FROM external_oidc_identities
     WHERE NEW.is_deactivated AND NOT OLD.is_deactivated AND user_pk=NEW.id;
