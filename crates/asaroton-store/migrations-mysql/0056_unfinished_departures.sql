-- What is still to be done for an account that was deactivated: its rooms to leave, and with
-- `erase` its data to delete. It is written with the deactivation and goes when all is done, so a
-- server that was stopped halfway goes on with it.
CREATE TABLE IF NOT EXISTS unfinished_departures (
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    erase BOOLEAN NOT NULL,
    since_ts BIGINT NOT NULL,
    UNIQUE KEY departed_user (user_hash)
) ENGINE=InnoDB;

-- The pushers of an account go with its deactivation. Those of accounts deactivated before:
DELETE p FROM pushers p JOIN users u ON u.user_hash=p.user_hash AND u.user_id=p.user_id
 WHERE u.is_deactivated;

-- The server that took a user's knock is the one to tell when it is withdrawn. NULL for an
-- invitation, and for a knock from before.
SET @via_ddl = IF(EXISTS(
    SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='invite_state' AND column_name='via'),
    'SELECT 1','ALTER TABLE invite_state ADD COLUMN via LONGBLOB');
PREPARE via_ddl FROM @via_ddl;
EXECUTE via_ddl;
DEALLOCATE PREPARE via_ddl;
