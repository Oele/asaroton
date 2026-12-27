-- The events of a room's timeline by the time that they say, for `/timestamp_to_event`.
CREATE INDEX events_room_time_idx ON events (room_id, origin_server_ts, stream_ordering)
    WHERE NOT rejected AND NOT outlier AND NOT soft_failed;
