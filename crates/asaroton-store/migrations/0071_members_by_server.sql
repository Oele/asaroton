-- Which servers are in a room, and who of one server: without reading every member of the room
-- (tracker #648). The queries write the expression in the same way, or the index is not used.
CREATE INDEX room_memberships_server_idx
    ON room_memberships (room_id, (substr(user_id, strpos(user_id, ':') + 1) COLLATE "C"))
    WHERE membership = 'join';
