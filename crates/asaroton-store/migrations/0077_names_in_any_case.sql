-- The accounts with a name in whatever case: one from before names were in lower case has capitals.
CREATE INDEX users_name_in_any_case ON users (lower(user_id COLLATE "C"));
