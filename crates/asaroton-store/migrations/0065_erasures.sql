-- An account that is given back can be erased again. Each erasure has its row: it is about what
-- the account sent before it, and about who joined a room after it.
ALTER TABLE erased_users DROP CONSTRAINT erased_users_pkey, ADD PRIMARY KEY (user_id, erased_at);
