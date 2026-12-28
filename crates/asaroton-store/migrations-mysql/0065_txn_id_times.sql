-- When a transaction ID was noted, by which old ones are forgotten (tracker #669). For those that
-- are there already it counts from now: the default is only for them.
SET @txn_time_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='event_txn_ids' AND column_name='created_ts'),
    'SELECT 1', CONCAT('ALTER TABLE event_txn_ids ADD COLUMN created_ts BIGINT NOT NULL DEFAULT ',
        CAST(UNIX_TIMESTAMP(NOW(3))*1000 AS SIGNED), ', ALGORITHM=INSTANT'));
PREPARE txn_time_ddl FROM @txn_time_ddl;
EXECUTE txn_time_ddl;
DEALLOCATE PREPARE txn_time_ddl;
ALTER TABLE event_txn_ids ALTER COLUMN created_ts DROP DEFAULT;
