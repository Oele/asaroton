-- What purges left behind until now (tracker #645): of an event that is gone, that an event before
-- it is missing, and the transaction ID that its sender's device knows it by.
DELETE FROM missing_events m
 WHERE NOT EXISTS (SELECT FROM events e WHERE e.event_id = m.referenced_by);
-- Such a row was written together with one that has the event, and that one did go. So look among
-- the events themselves only for the rows that are alone.
CREATE TEMPORARY TABLE alone ON COMMIT DROP AS
    SELECT t.ctid AS place, substr(t.txn_id, 7) AS event_id FROM event_txn_ids t
     WHERE t.txn_id LIKE 'event:%'
       AND NOT EXISTS (SELECT FROM event_txn_ids o WHERE o.event_id = substr(t.txn_id, 7));
ANALYZE alone;
DELETE FROM event_txn_ids t USING alone
 WHERE t.ctid = alone.place
   AND NOT EXISTS (SELECT FROM events e WHERE e.event_id = alone.event_id);
