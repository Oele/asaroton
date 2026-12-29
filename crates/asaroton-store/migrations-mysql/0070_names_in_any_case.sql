-- The accounts with a name in whatever case: one from before names were in lower case has capitals.
-- The column is not stored, only the index on it is: so the table is not written anew.
SET @column_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='users' AND column_name='any_case_hash'),
    'SELECT 1','ALTER TABLE users ADD COLUMN any_case_hash BINARY(32)
     GENERATED ALWAYS AS (UNHEX(SHA2(LOWER(CONVERT(user_id USING utf8mb4)),256))) VIRTUAL');
PREPARE column_ddl FROM @column_ddl;
EXECUTE column_ddl;
DEALLOCATE PREPARE column_ddl;
SET @index_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='users' AND index_name='users_name_in_any_case'),
    'SELECT 1','ALTER TABLE users ADD KEY users_name_in_any_case (any_case_hash)');
PREPARE index_ddl FROM @index_ddl;
EXECUTE index_ddl;
DEALLOCATE PREPARE index_ddl;
