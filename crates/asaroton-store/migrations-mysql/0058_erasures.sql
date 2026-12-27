-- An account that is given back can be erased again. Each erasure has its row: it is about what
-- the account sent before it, and about who joined a room after it.
SET @erasure_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
    AND table_name='erased_users' AND index_name='erased_user_identity' AND column_name='erased_at'),
    'SELECT 1','ALTER TABLE erased_users DROP INDEX erased_user_identity,
        ADD UNIQUE KEY erased_user_identity (user_hash, erased_at)');
PREPARE erasure_ddl FROM @erasure_ddl;
EXECUTE erasure_ddl;
DEALLOCATE PREPARE erasure_ddl;
