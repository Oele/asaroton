-- Whose new name or picture is not in all their rooms yet. It is written with the profile and goes
-- when all is done, so a server that was stopped halfway goes on with it. `events_at` is the
-- position of the events at the change: a room is done when the user's member event there is newer.
-- `change_no` goes up with a change that comes before the last one is done.
CREATE TABLE IF NOT EXISTS unfinished_profiles (
    user_id LONGBLOB NOT NULL,
    user_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(user_id,256))) STORED,
    events_at BIGINT NOT NULL,
    change_no BIGINT NOT NULL,
    since_ts BIGINT NOT NULL,
    UNIQUE KEY changed_user (user_hash)
) ENGINE=InnoDB;
