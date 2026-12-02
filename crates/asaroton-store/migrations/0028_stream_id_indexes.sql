-- The newest position of each stream is read with MAX(stream_id) for every sync request and
-- every wake-up of a waiting one (`committed_positions`). These three tables had no index that
-- leads with stream_id, so each MAX was a scan of the whole table: 40-90 ms on a lab database
-- with 746k account data rows, enough to hold all pool connections under load (tracker 130).
-- With these, each MAX reads one index entry.
CREATE INDEX account_data_stream_id_idx ON account_data (stream_id);
CREATE INDEX receipts_stream_id_idx ON receipts (stream_id);
CREATE INDEX push_rules_stream_id_idx ON push_rules (stream_id);
