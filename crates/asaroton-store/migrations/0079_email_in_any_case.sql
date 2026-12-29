-- The email addresses in whatever case. What is there stays as it is, also where two accounts have
-- the same address in another case.
CREATE INDEX user_threepids_in_any_case ON user_threepids (lower(address COLLATE "C"));
