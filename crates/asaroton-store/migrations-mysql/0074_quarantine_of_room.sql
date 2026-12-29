-- The room that a file is in quarantine for. NULL when it is there by itself, with the files of a
-- user or for more than one room, and for one that was put there before this: the quarantine of a
-- room is lifted from what it put there.
SET @column_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='media' AND column_name='quarantine_room'),
    'SELECT 1','ALTER TABLE media ADD COLUMN quarantine_room LONGTEXT, ALGORITHM=INSTANT');
PREPARE column_ddl FROM @column_ddl;
EXECUTE column_ddl;
DEALLOCATE PREPARE column_ddl;
