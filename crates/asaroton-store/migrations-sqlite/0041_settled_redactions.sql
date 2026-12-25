-- What was stored before the server did this itself (tracker #496). Redactions that wait for an
-- event go when that event is here and they do not reach it, and when an earlier one that waits
-- reaches the same. Memberships whose event is redacted lose the name and the picture.
--
-- Each row is looked up by the key of its event: CROSS JOIN keeps the tables in this order.
DELETE FROM waiting_redactions WHERE event_id IN (
    SELECT w.event_id FROM waiting_redactions w
      CROSS JOIN events r ON r.event_id = w.event_id
      CROSS JOIN events t ON t.event_id = w.redacts
     WHERE NOT (r.room_id = t.room_id AND CASE w.reach
            WHEN 'room' THEN TRUE
            WHEN 'server' THEN substr(r.sender, instr(r.sender, ':') + 1)
                             = substr(t.sender, instr(t.sender, ':') + 1)
            ELSE r.sender = t.sender END));

DELETE FROM waiting_redactions WHERE event_id IN (
    SELECT event_id FROM (
        SELECT w.event_id, row_number() OVER (
                   PARTITION BY w.redacts, w.reach, r.room_id, CASE w.reach
                       WHEN 'room' THEN ''
                       WHEN 'server' THEN substr(r.sender, instr(r.sender, ':') + 1)
                       ELSE r.sender END
                   ORDER BY r.stream_ordering) AS place
          FROM waiting_redactions w CROSS JOIN events r ON r.event_id = w.event_id)
     WHERE place > 1);

UPDATE room_memberships SET display_name = NULL, avatar_url = NULL
 WHERE (display_name IS NOT NULL OR avatar_url IS NOT NULL)
   AND EXISTS (SELECT 1 FROM events e
                WHERE e.event_id = room_memberships.event_id AND e.original_json IS NOT NULL);
