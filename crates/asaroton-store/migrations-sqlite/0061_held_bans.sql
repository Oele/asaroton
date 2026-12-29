-- Bans and kicks that are not in the state of their room, as they cite a member event of their user
-- that cannot be checked here. What that user sends is soft-failed as long as such a row counts.
CREATE TABLE held_bans (
    room_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    is_ban INTEGER NOT NULL CHECK (is_ban IN (0, 1)),
    depth INTEGER NOT NULL,
    -- The member event of the user in the state of the room by then.
    member_event TEXT,
    PRIMARY KEY (room_id, user_id)
) STRICT, WITHOUT ROWID;
