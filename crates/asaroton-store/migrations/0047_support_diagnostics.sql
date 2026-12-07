-- Consent-bound support diagnostics with short-lived credentials separate from Matrix sessions.
CREATE TABLE support_requests (
    request_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    operator_id TEXT NOT NULL,
    operator_session TEXT NOT NULL,
    reason TEXT NOT NULL,
    phase VARCHAR(12) NOT NULL,
    requested_ts BIGINT NOT NULL,
    expires_ts BIGINT NOT NULL,
    decided_ts BIGINT,
    issued_ts BIGINT,
    closed_ts BIGINT,
    closed_by TEXT,
    ticket_digest TEXT
);
CREATE TABLE support_reads (
    seq BIGSERIAL PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES support_requests(request_id),
    read_ts BIGINT NOT NULL,
    operation VARCHAR(16) NOT NULL,
    room_id TEXT
);
CREATE INDEX support_account_history ON support_requests(account_id, requested_ts);
CREATE INDEX support_request_reads ON support_reads(request_id, seq);
