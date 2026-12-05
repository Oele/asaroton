-- Only registrations that accepted terms have a row. Earlier accounts have no recorded acceptance.
CREATE TABLE registration_terms_acceptances (
    user_id TEXT PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
    version TEXT NOT NULL CHECK (version <> ''),
    url TEXT NOT NULL CHECK (url <> ''),
    accepted_ts BIGINT NOT NULL
);
