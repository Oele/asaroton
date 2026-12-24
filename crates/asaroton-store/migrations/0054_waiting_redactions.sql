-- Accepted redactions that could not be applied yet: the event they name is not here, is
-- rejected, or is not theirs to redact (tracker #461). Every event that is stored is looked up
-- here by `redacts`, so that one that comes after its redaction is redacted as it is stored.
-- `reach` is what the redaction may redact, decided when it was received.
CREATE TABLE waiting_redactions (
    event_id TEXT PRIMARY KEY,
    redacts  TEXT NOT NULL,
    reach    TEXT NOT NULL CHECK (reach IN ('room', 'server', 'sender'))
);
CREATE INDEX waiting_redactions_target_idx ON waiting_redactions (redacts);
