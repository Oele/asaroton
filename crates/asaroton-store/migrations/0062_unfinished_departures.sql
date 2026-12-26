-- What is still to be done for an account that was deactivated: its rooms to leave, and with
-- `erase` its data to delete. It is written with the deactivation and goes when all is done, so a
-- server that was stopped halfway goes on with it.
CREATE TABLE unfinished_departures (
    user_id  TEXT PRIMARY KEY,
    erase    BOOLEAN NOT NULL,
    since_ts BIGINT NOT NULL
);

-- The pushers of an account go with its deactivation. Those of accounts deactivated before:
DELETE FROM pushers WHERE user_id IN (SELECT user_id FROM users WHERE is_deactivated);

-- The server that took a user's knock is the one to tell when it is withdrawn. NULL for an
-- invitation, and for a knock from before.
ALTER TABLE invite_state ADD COLUMN via TEXT;
