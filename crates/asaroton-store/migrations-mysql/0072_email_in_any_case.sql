-- The email addresses in whatever case. What is there stays as it is, also where two accounts have
-- the same address in another case.
-- The column is not stored, only the index on it is: so the table is not written anew.
SET @column_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='user_threepids' AND column_name='any_case_hash'),
    'SELECT 1','ALTER TABLE user_threepids ADD COLUMN any_case_hash BINARY(32)
     GENERATED ALWAYS AS (UNHEX(SHA2(LOWER(CONVERT(address USING utf8mb4)),256))) VIRTUAL');
PREPARE column_ddl FROM @column_ddl;
EXECUTE column_ddl;
DEALLOCATE PREPARE column_ddl;
SET @index_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='user_threepids' AND index_name='user_threepids_in_any_case'),
    'SELECT 1','ALTER TABLE user_threepids ADD KEY user_threepids_in_any_case (any_case_hash)');
PREPARE index_ddl FROM @index_ddl;
EXECUTE index_ddl;
DEALLOCATE PREPARE index_ddl;
