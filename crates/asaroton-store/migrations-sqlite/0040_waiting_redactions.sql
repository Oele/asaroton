-- Accepted redactions that could not be applied yet, looked up by the event they name whenever
-- an event is stored (tracker #461). `reach` is what the redaction may redact.
CREATE TABLE waiting_redactions (
    event_id TEXT PRIMARY KEY REFERENCES events(event_id) ON DELETE CASCADE,
    redacts TEXT NOT NULL,
    reach TEXT NOT NULL CHECK (reach IN ('room', 'server', 'sender'))
) STRICT, WITHOUT ROWID;
CREATE INDEX waiting_redactions_target_idx ON waiting_redactions (redacts);
