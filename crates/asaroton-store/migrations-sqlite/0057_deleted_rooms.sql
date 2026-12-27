-- Rooms that were deleted and of which something is left. What belongs to their events goes in
-- parts, and the row goes with the last of it. Until then nobody makes such a room known again.
CREATE TABLE deleted_rooms (
    room_id TEXT NOT NULL PRIMARY KEY
) STRICT, WITHOUT ROWID;
