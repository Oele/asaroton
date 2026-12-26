-- The refresh tokens that replace each other begin with the same characters: found by those, a
-- token that was replaced can be told from one that never was.
SET @line_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='refresh_tokens' AND index_name='refresh_line'),
    'SELECT 1','ALTER TABLE refresh_tokens ADD INDEX refresh_line (token(32))');
PREPARE line_ddl FROM @line_ddl;
EXECUTE line_ddl;
DEALLOCATE PREPARE line_ddl;
