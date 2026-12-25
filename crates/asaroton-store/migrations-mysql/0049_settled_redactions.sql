-- What was stored before the server did this itself (tracker #496). Redactions that wait for an
-- event go when that event is here and they do not reach it, and when an earlier one that waits
-- reaches the same. Memberships whose event is redacted lose the name and the picture.
--
-- Each row is looked up by the key of its event: STRAIGHT_JOIN keeps the tables in this order.
-- Each statement finds nothing left to do when it runs a second time.
DELETE w FROM waiting_redactions w
  STRAIGHT_JOIN events r ON r.id = w.event_pk
  STRAIGHT_JOIN events t ON t.event_hash = w.redacts_hash AND t.event_id = w.redacts
 WHERE NOT (r.room_pk = t.room_pk AND CASE w.reach
        WHEN 'room' THEN TRUE
        WHEN 'server' THEN SUBSTRING(r.sender, LOCATE(':', r.sender) + 1)
                         = SUBSTRING(t.sender, LOCATE(':', t.sender) + 1)
        ELSE r.sender = t.sender END);

DELETE w FROM (
    SELECT q.event_pk, ROW_NUMBER() OVER (
               PARTITION BY q.redacts_hash, q.reach, r.room_pk, CASE q.reach
                   WHEN 'room' THEN ''
                   WHEN 'server' THEN SHA2(SUBSTRING(r.sender, LOCATE(':', r.sender) + 1), 256)
                   ELSE SHA2(r.sender, 256) END
               ORDER BY r.stream_ordering) AS place
      FROM waiting_redactions q STRAIGHT_JOIN events r ON r.id = q.event_pk
 ) same
  STRAIGHT_JOIN waiting_redactions w ON w.event_pk = same.event_pk
 WHERE same.place > 1;

UPDATE room_memberships m STRAIGHT_JOIN events e ON e.id = m.event_pk
   SET m.display_name = NULL, m.avatar_url = NULL
 WHERE e.original_json IS NOT NULL
   AND (m.display_name IS NOT NULL OR m.avatar_url IS NOT NULL);
