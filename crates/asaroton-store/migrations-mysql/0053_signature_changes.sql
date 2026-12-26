-- A change that only one user is to hear of: they signed somebody else's key, and nobody but them
-- is shown that signature.
SET @only_for_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='device_list_changes' AND column_name='only_for'),
    'SELECT 1','ALTER TABLE device_list_changes ADD COLUMN only_for LONGBLOB');
PREPARE only_for_ddl FROM @only_for_ddl;
EXECUTE only_for_ddl;
DEALLOCATE PREPARE only_for_ddl;
