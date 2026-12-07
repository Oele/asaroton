-- A mailbox may not have an ownership row yet. Its hash is sufficient for
-- coordinating writers and keeps removed addresses out of the lock table.
CREATE TABLE IF NOT EXISTS email_address_locks (
    address_hash BINARY(32) PRIMARY KEY
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS account_email_proofs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_pk BIGINT NOT NULL,
    purpose VARBINARY(6) NOT NULL CHECK (purpose IN ('verify','reset')),
    address LONGBLOB NOT NULL,
    address_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(address,256))) STORED,
    digest LONGBLOB NOT NULL,
    digest_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(digest,256))) STORED,
    credential_version BIGINT NOT NULL,
    expires_ts BIGINT NOT NULL,
    claimed BOOLEAN NOT NULL DEFAULT FALSE,
    reset_marker TINYINT GENERATED ALWAYS AS (IF(purpose='reset',1,NULL)) STORED,
    CHECK (NOT claimed OR purpose='reset'),
    UNIQUE KEY email_proof_digest (digest_hash),
    UNIQUE KEY email_proof_scope (user_pk,purpose,address_hash),
    UNIQUE KEY email_reset_owner (user_pk,reset_marker),
    KEY mailbox_proofs (address_hash),
    KEY email_proof_expiry (expires_ts),
    FOREIGN KEY (user_pk) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- Classic, OAuth and direct database writers all invalidate outstanding
-- proofs within the transaction that changes the credential or ownership.
-- standalone trigger
CREATE TRIGGER IF NOT EXISTS email_credential_change AFTER UPDATE ON users FOR EACH ROW
    DELETE FROM account_email_proofs
     WHERE OLD.credential_version<>NEW.credential_version AND user_pk=NEW.id;

-- standalone trigger
CREATE TRIGGER IF NOT EXISTS email_address_attached AFTER INSERT ON user_threepids FOR EACH ROW
    DELETE FROM account_email_proofs
     WHERE NEW.medium=_binary'email' AND address_hash=UNHEX(SHA2(NEW.address,256))
       AND address=NEW.address AND purpose='verify';

-- standalone trigger
CREATE TRIGGER IF NOT EXISTS email_address_removed AFTER DELETE ON user_threepids FOR EACH ROW
    DELETE FROM account_email_proofs
     WHERE OLD.medium=_binary'email' AND address_hash=UNHEX(SHA2(OLD.address,256))
       AND address=OLD.address AND (purpose='verify' OR user_pk=OLD.user_pk);
