INSERT INTO rooms (room_id, room_version, is_public, created_ts) VALUES
    ('!alpha:x', '10', TRUE, 10), ('!beta:x', '10', TRUE, 10), ('!new:x', '10', FALSE, 20);
INSERT INTO room_aliases (alias, room_id, created_ts) VALUES ('#Hidden%_Alias:x', '!new:x', 20);
INSERT INTO events
    (stream_ordering, event_id, room_id, event_type, state_key, sender, origin_server_ts, depth, json, received_ts) VALUES
    (0, '$c', '!new:x', 'm.room.create', '', '@a:x', 0, 0, '{"content":{"type":"m.space"}}', 0),
    (1, '$n', '!alpha:x', 'm.room.name', '', '@a:x', 0, 1, '{"content":{"name":"Élan\u0000Group"}}', 0),
    (2, '$p', '!alpha:x', 'm.room.topic', '', '@a:x', 0, 2, '{"content":{"topic":7}}', 0),
    (3, '$a', '!alpha:x', 'm.room.canonical_alias', '', '@a:x', 0, 3, '{"content":{"alias":"#Public:x"}}', 0),
    (4, '$m', '!beta:x', 'm.room.message', NULL, '@a:x', 0, 1, '{"content":{"body":"Chat"}}', 0),
    (5, '$r', '!beta:x', 'm.room.redaction', NULL, '@a:x', 0, 2, '{}', 0),
    (6, '$u', '!new:x', 'm.room.name', 'individual', '@a:x', 0, 1, '{"content":{"name":"Other"}}', 0),
    (-1, '$e', '!beta:x', 'm.room.encryption', '', '@a:x', 0, 3, '{"content":{}}', 0),
    (-2, '$k', '!beta:x', 'm.room.create', 'not empty', '@a:x', 0, 4, '{"content":{"type":"other"}}', 0);
INSERT INTO current_state_events (room_id, event_type, state_key, event_id)
    SELECT room_id, event_type, state_key, event_id FROM events WHERE state_key IS NOT NULL;
