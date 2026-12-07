-- Consent-bound support diagnostics with short-lived credentials separate from Matrix sessions.
CREATE TABLE IF NOT EXISTS support_requests (
    request_id VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    account_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    operator_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    operator_session VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    reason TEXT NOT NULL,
    phase VARCHAR(12) NOT NULL,
    requested_ts BIGINT NOT NULL,
    expires_ts BIGINT NOT NULL,
    decided_ts BIGINT,
    issued_ts BIGINT,
    closed_ts BIGINT,
    closed_by VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
    ticket_digest VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin,
    INDEX support_account_history(account_id, requested_ts)
);
CREATE TABLE IF NOT EXISTS support_reads (
    seq BIGINT AUTO_INCREMENT PRIMARY KEY,
    request_id VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL REFERENCES support_requests(request_id),
    read_ts BIGINT NOT NULL,
    operation VARCHAR(16) NOT NULL,
    room_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
    INDEX support_request_reads(request_id, seq)
);
