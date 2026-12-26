-- A one-time key that was given out stays known for a day: a client that uploads its keys once
-- more, because the answer got lost, does not bring it back.
SET @claimed_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='one_time_keys' AND column_name='claimed_ts'),
    'SELECT 1','ALTER TABLE one_time_keys ADD COLUMN claimed_ts BIGINT');
PREPARE claimed_ddl FROM @claimed_ddl;
EXECUTE claimed_ddl;
DEALLOCATE PREPARE claimed_ddl;
