#!/usr/bin/env python3
"""A local database failure must not shorten a federation retry delay.

Simulate read and write failures in the disposable PostgreSQL database owned
by run_lab. Neither worker gets another message to wake it after recovery.
"""
import time

from fedlab import check, query, run_lab, wait_for
from fedsendertest import markers, same_transaction


def queued(peer):
    return query(f"SELECT id FROM federation_outbox WHERE destination = '{peer.name}'")


def observe_failure(hs, peer, operation, sent):
    def logged():
        return any(f"destination={peer.name}" in line for line in hs.log_lines(operation))

    wait_for(lambda: logged() or peer.count() > sent, 5)
    check(logged(), f"{operation}: the sender reports the local failure")
    check(peer.count() == sent and len(queued(peer)) == 1,
          f"{operation}: the message stays queued without another send")


def failed_read(hs, token, peer):
    now = int(time.time() * 1000)
    query(f"""
        INSERT INTO federation_destinations (destination, failure_ts, retry_last_ts, retry_interval_ms)
        VALUES ('{peer.name}', {now}, {now}, 10000);
        ALTER TABLE federation_destinations RENAME COLUMN last_failure TO lab_hidden;
    """)
    try:
        hs.to_device(token, peer, "read")
        observe_failure(hs, peer, "reading federation retry state", 0)
    finally:
        query("ALTER TABLE federation_destinations RENAME COLUMN lab_hidden TO last_failure")

    check(wait_for(lambda: not queued(peer), 15, 0.25), "read: the queue drains after recovery")
    requests = peer.requests()
    offsets = [r["t"] - now / 1000 for r in requests]
    check(len(requests) == 1 and markers(requests[0]) == ["read"] and offsets[0] >= 10,
          f"read: the marker arrives once after the stored 10 s wait (sent at {offsets} s)")


def failed_write(hs, token, peer):
    peer.script.append((429, {"errcode": "M_LIMIT_EXCEEDED"}, {"Retry-After": "10"}))
    query(f"""ALTER TABLE federation_destinations ADD CONSTRAINT lab_reject_retry
              CHECK (destination <> '{peer.name}')""")
    try:
        hs.to_device(token, peer, "write")
        observe_failure(hs, peer, "saving federation retry state", 1)
        seen = int(time.time() * 1000)
    finally:
        query("ALTER TABLE federation_destinations DROP CONSTRAINT lab_reject_retry")

    def saved():
        return query(f"""SELECT retry_last_ts FROM federation_destinations
                         WHERE destination = '{peer.name}' AND retry_interval_ms = 10000
                         AND retry_last_ts <= {seen}""")

    wait_for(lambda: peer.count() > 1 or saved(), 8, 0.25)
    check(bool(saved()) and peer.count() == 1, "write: the original retry time is saved before retrying")
    check(wait_for(lambda: not queued(peer), 15, 0.25), "write: the queue drains after recovery")
    requests = peer.requests()
    offsets = [r["t"] - requests[0]["t"] for r in requests]
    check(len(requests) == 2 and markers(requests[1]) == ["write"] and offsets[1] >= 9.99,
          f"write: the marker is retried once after Retry-After of 10 s (sent at {offsets} s)")
    same_transaction(requests, "write")


def run(hs, peers):
    _, token = hs.register("alice")
    failed_read(hs, token, peers["read"])
    failed_write(hs, token, peers["write"])


if __name__ == "__main__":
    run_lab(["read", "write"], run)
