-- The refresh tokens that replace each other begin with the same characters: found by those, a
-- token that was replaced can be told from one that never was.
CREATE INDEX refresh_tokens_line_idx ON refresh_tokens (token COLLATE "C");
