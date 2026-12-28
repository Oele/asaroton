-- Whose new name or picture is not in all their rooms yet. It is written with the profile and goes
-- when all is done, so a server that was stopped halfway goes on with it. `events_at` is the
-- position of the events at the change: a room is done when the user's member event there is newer.
-- `change_no` goes up with a change that comes before the last one is done.
CREATE TABLE unfinished_profiles (
    user_id TEXT PRIMARY KEY,
    events_at INTEGER NOT NULL,
    change_no INTEGER NOT NULL,
    since_ts INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
