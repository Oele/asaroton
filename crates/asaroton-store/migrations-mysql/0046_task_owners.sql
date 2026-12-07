SET @task_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='admin_room_tasks' AND column_name='task_owner'),
    'SELECT 1','ALTER TABLE admin_room_tasks ADD COLUMN task_owner VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin');
PREPARE task_ddl FROM @task_ddl;
EXECUTE task_ddl;
DEALLOCATE PREPARE task_ddl;
