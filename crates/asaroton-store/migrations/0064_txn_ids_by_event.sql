-- A purge deletes the transaction IDs of the events that go, a part of the room at a time
-- (tracker #602). Without this, each part reads the whole table, which has two rows for every
-- message that a client sent.
CREATE INDEX event_txn_ids_event_idx ON event_txn_ids (event_id);
