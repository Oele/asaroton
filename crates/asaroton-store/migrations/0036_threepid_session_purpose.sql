-- Verifications issued before this migration were for adding an address to an account.
ALTER TABLE threepid_sessions ADD COLUMN purpose TEXT NOT NULL DEFAULT 'add'
    CHECK (purpose IN ('add', 'registration'));
DROP INDEX threepid_sessions_secret_idx;
CREATE UNIQUE INDEX threepid_sessions_secret_idx
    ON threepid_sessions (client_secret, medium, address, purpose);

-- Verified-email registrations preserve the local-part case even when removing an address later.
ALTER TABLE users ADD COLUMN email_signup BOOLEAN NOT NULL DEFAULT FALSE;
