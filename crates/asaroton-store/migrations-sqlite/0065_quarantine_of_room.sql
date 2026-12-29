-- The room that a file is in quarantine for. NULL when it is there by itself, with the files of a
-- user or for more than one room, and for one that was put there before this: the quarantine of a
-- room is lifted from what it put there.
ALTER TABLE media ADD COLUMN quarantine_room TEXT;
