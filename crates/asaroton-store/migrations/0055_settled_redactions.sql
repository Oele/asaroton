-- What was stored before the server did this itself (tracker #496). Redactions that wait for an
-- event go when that event is here and they do not reach it, and when an earlier one that waits
-- reaches the same. Memberships whose event is redacted lose the name and the picture.
--
-- Each row is looked up by the key of its event. Without these settings the planner may read the
-- whole table of events instead.
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;

DELETE FROM waiting_redactions w USING events r, events t
 WHERE r.event_id = w.event_id AND t.event_id = w.redacts
   AND NOT (r.room_id = t.room_id AND CASE w.reach
        WHEN 'room' THEN TRUE
        WHEN 'server' THEN substr(r.sender, strpos(r.sender, ':') + 1)
                         = substr(t.sender, strpos(t.sender, ':') + 1)
        ELSE r.sender = t.sender END);

DELETE FROM waiting_redactions w USING (
    SELECT q.event_id, row_number() OVER (
               PARTITION BY q.redacts, q.reach, r.room_id, CASE q.reach
                   WHEN 'room' THEN ''
                   WHEN 'server' THEN substr(r.sender, strpos(r.sender, ':') + 1)
                   ELSE r.sender END
               ORDER BY r.stream_ordering) AS place
      FROM waiting_redactions q JOIN events r ON r.event_id = q.event_id
 ) same
 WHERE same.event_id = w.event_id AND same.place > 1;

UPDATE room_memberships m SET display_name = NULL, avatar_url = NULL
  FROM events e
 WHERE e.event_id = m.event_id AND e.original_json IS NOT NULL
   AND (m.display_name IS NOT NULL OR m.avatar_url IS NOT NULL);
