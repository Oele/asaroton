SET @repair_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='background_jobs' AND column_name='repaired'),
    'SELECT 1','ALTER TABLE background_jobs ADD COLUMN repaired BIGINT NOT NULL DEFAULT 0');
PREPARE repair_ddl FROM @repair_ddl;
EXECUTE repair_ddl;
DEALLOCATE PREPARE repair_ddl;
