-- Expired proofs are swept by timestamp. If the process stopped after ALTER
-- committed, rerunning the pending migration must preserve its existing index.
SET @threepid_expiry_ddl = IF(
    EXISTS (SELECT 1 FROM information_schema.statistics
            WHERE table_schema=DATABASE() AND table_name='threepid_sessions'
              AND index_name='threepid_expiry' AND seq_in_index=1 AND column_name='expires_ts'),
    'SELECT 1',
    'ALTER TABLE threepid_sessions ADD INDEX threepid_expiry (expires_ts)'
);
PREPARE threepid_expiry_index FROM @threepid_expiry_ddl;
EXECUTE threepid_expiry_index;
DEALLOCATE PREPARE threepid_expiry_index;
