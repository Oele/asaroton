#!/usr/bin/env python3
"""Local database failures must not shorten a retry delay, strand a message
or resend a transaction after a definite answer.

Simulate read and write failures in the disposable PostgreSQL database owned
by run_lab. The sender must drain the queue on its own after recovery.
"""
import time

from fedlab import check, postgres_only, query, run_lab, wait_for
from fedsendertest import markers, same_transaction
from roomadminfedtest import API, ok, room_path


def queued(peer):
    return query(f"SELECT id FROM federation_outbox WHERE destination = '{peer.name}'")


def fail_first_delete(peer):
    # A sequence keeps its advance when the DELETE rolls back. Reset the
    # fixture for each case and leave other destinations alone.
    query(f"""
        DROP TRIGGER IF EXISTS lab_delete ON federation_outbox;
        DROP FUNCTION IF EXISTS lab_fail_delete();
        DROP SEQUENCE IF EXISTS lab_delete;
        DROP TABLE IF EXISTS lab_receipts;
        CREATE SEQUENCE lab_delete;
        CREATE TABLE lab_receipts (id bigint, delivered bigint);
        CREATE FUNCTION lab_fail_delete() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('lab_delete') = 1 THEN
                RAISE EXCEPTION 'lab outbox deletion failed';
            END IF;
            INSERT INTO lab_receipts SELECT OLD.id, last_successful_ts
                FROM federation_destinations WHERE destination = OLD.destination;
            RETURN OLD;
        END;
        $$;
        CREATE TRIGGER lab_delete BEFORE DELETE ON federation_outbox
            FOR EACH ROW WHEN (OLD.destination = '{peer.name}')
            EXECUTE FUNCTION lab_fail_delete();
    """)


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


def failed_batch_delete(hs, token, peer, *, accepted):
    marker = "accepted" if accepted else "rejected"
    if not accepted:
        peer.script.append((400, {"errcode": "M_BAD_JSON", "error": "mock"}))
    fail_first_delete(peer)
    hs.to_device(token, peer, marker)
    check(wait_for(lambda: query("SELECT is_called FROM lab_delete") == [["t"]], 5),
          f"{peer.label}: the first attempt to delete the {marker} transaction failed")
    seen = int(time.time() * 1000)
    first = queued(peer)
    hs.to_device(token, peer, "later")
    rows = queued(peer)
    check(len(first) == 1 and len(rows) == 2 and first[0] in rows and peer.count() == 1,
          f"{peer.label}: the later message joins the queue before the local retry")

    check(wait_for(lambda: not queued(peer), 15, 0.25), f"{peer.label}: the queue drains without another enqueue")
    requests = peer.requests()
    got = [markers(r) for r in requests]
    check(got == [[marker], ["later"]] and requests[0]["txn"] != requests[1]["txn"],
          f"{peer.label}: only the later message goes out in a new transaction ({got})")
    operation = "saving transaction receipt" if accepted else "deleting federation outbox items"
    check(any(f"destination={peer.name}" in line for line in hs.log_lines(operation)),
          f"{peer.label}: the sender reports the local error")
    if accepted and requests and first:
        # The second receipt overwrites the first one in federation_destinations.
        # Inspect the timestamp recorded at deletion of the original row.
        start = int(requests[0]["t"] * 1000)
        check(query(f"SELECT id FROM lab_receipts WHERE delivered BETWEEN {start} AND {seen}") == first,
              "receipt: the first receipt keeps its original delivery time")


def failed_room_receipt(hs, token, peer):
    mixed, other, refused = [
        ok(hs, "POST", API + "/createRoom", {"room_version": "11"}, token)["room_id"]
        for _ in range(3)
    ]
    messages = [(mixed, "first"), (other, "independent"), (mixed, "middle"),
                (mixed, "latest"), (mixed, "declined"), (refused, "none")]
    events = {}
    for room, marker in messages:
        path = room_path(room) + "/send/m.room.message/" + marker
        events[marker] = ok(hs, "PUT", path, {"msgtype": "m.text", "body": marker}, token)["event_id"]

    # Queue only these real PDUs together before the startup scan, without join traffic.
    hs.stop()
    fail_first_delete(peer)
    now = int(time.time() * 1000)
    # The highest accepted position in the mixed room is neither first nor last.
    order = ["first", "independent", "latest", "middle", "declined", "none"]
    for marker in order:
        query(f"""INSERT INTO federation_outbox (destination, kind, event_id, created_ts)
                  VALUES ('{peer.name}', 'pdu', '{events[marker]}', {now})""")
    rows = sorted(queued(peer))
    peer.script.append((200, {"pdus": {
        events["declined"]: {"error": "local fixture policy"},
        events["none"]: {"error": "local fixture policy"},
    }}))

    def checkpoints():
        return sorted(query(f"""SELECT room_id, stream_ordering FROM federation_delivered_rooms
                                WHERE destination = '{peer.name}'"""))

    hs.start()
    check(wait_for(lambda: any(f"destination={peer.name}" in line
                               for line in hs.log_lines("saving transaction receipt")), 5),
          "rooms: the sender reports the failed receipt write")
    check(len(rows) == len(messages) and sorted(queued(peer)) == rows and not checkpoints(),
          "rooms: the failed write leaves every row queued and no room progress")
    check(wait_for(lambda: not queued(peer), 15, 0.25), "rooms: the local retry drains the batch")
    batches = [[pdu["content"]["body"] for pdu in r["body"]["pdus"]] for r in peer.requests()]
    check(batches == [order], f"rooms: one mixed transaction ({batches})")
    expected = sorted(query(f"""SELECT room_id, stream_ordering FROM events
                               WHERE event_id IN ('{events["latest"]}', '{events["independent"]}')"""))
    actual = checkpoints()
    check(len(expected) == 2 and actual == expected,
          f"rooms: only the highest accepted position per room survives ({actual}, expected {expected})")


def failed_empty_delete(hs, peer):
    # Start with a PDU whose event no longer exists. No new enqueue wakes this peer.
    hs.stop()
    fail_first_delete(peer)
    query(f"""INSERT INTO federation_outbox (destination, kind, event_id, created_ts)
              VALUES ('{peer.name}', 'pdu', '$vanished', {int(time.time() * 1000)})""")
    started = time.monotonic()
    hs.start()
    check(wait_for(lambda: not queued(peer), 15, 0.25), "empty: the queue drains after recovery")
    elapsed = time.monotonic() - started
    [[attempts]] = query("SELECT last_value FROM lab_delete")
    reads = [line for line in hs.log_lines("queued event vanished") if "event_id=$vanished" in line]
    check(attempts == "2" and len(reads) == 1 and elapsed >= 5,
          f"empty: retry only the deletion ({attempts} delete attempts, {len(reads)} event reads in {elapsed:.2f} s)")
    check(any(f"destination={peer.name}" in line for line in hs.log_lines("deleting federation outbox items")),
          "empty: the sender reports the local deletion failure")
    state = query(f"SELECT failure_ts FROM federation_destinations WHERE destination = '{peer.name}'")
    check(peer.count() == 0 and not state, "empty: no transaction or failure recorded for the peer")


def failed_startup_scan(hs, token, peer):
    # Keep a real to-device message queued until the first server stops.
    now = int(time.time() * 1000)
    query(f"""INSERT INTO federation_destinations (destination, failure_ts, retry_last_ts, retry_interval_ms)
              VALUES ('{peer.name}', {now}, {now}, 60000)""")
    hs.to_device(token, peer, "startup")
    hs.stop()
    rows = queued(peer)
    check(len(rows) == 1 and peer.count() == 0, "startup: the marker is queued before the restart")

    # Remove the delay, but make the startup query for destinations fail.
    error = "could not read federation outbox"
    previous = len(hs.log_lines(error))
    query(f"""
        UPDATE federation_destinations SET retry_interval_ms = 0 WHERE destination = '{peer.name}';
        ALTER TABLE federation_outbox RENAME COLUMN destination TO lab_hidden;
    """)
    try:
        hs.start()
        check(wait_for(lambda: len(hs.log_lines(error)) > previous, 5),
              "startup: the restarted sender reports the failed scan")
        retained = query(f"SELECT id FROM federation_outbox WHERE lab_hidden = '{peer.name}'")
        check(retained == rows and peer.count() == 0, "startup: the same row survives the failed scan")
    finally:
        query("ALTER TABLE federation_outbox RENAME COLUMN lab_hidden TO destination")

    check(wait_for(lambda: not queued(peer), 15, 0.25), "startup: the queue drains after recovery")
    requests = peer.requests()
    check(len(requests) == 1 and markers(requests[0]) == ["startup"],
          "startup: the marker arrives once without another enqueue or restart")


def queued_during_backoff(hs, token, peer):
    """What is queued for a server in its backoff waits there: its retry state is not read again."""
    now = int(time.time() * 1000)
    query(f"""INSERT INTO federation_destinations (destination, failure_ts, retry_last_ts, retry_interval_ms)
              VALUES ('{peer.name}', {now}, {now}, 12000)""")
    hs.to_device(token, peer, "first")
    time.sleep(1)
    query("ALTER TABLE federation_destinations RENAME COLUMN last_failure TO lab_hidden")
    try:
        hs.to_device(token, peer, "second")
        time.sleep(2)
        reads = [line for line in hs.log_lines("reading federation retry state") if f"destination={peer.name}" in line]
        check(not reads and peer.count() == 0, f"backoff: nothing is read for what is queued in it ({len(reads)} reads)")
    finally:
        query("ALTER TABLE federation_destinations RENAME COLUMN lab_hidden TO last_failure")
    check(wait_for(lambda: not queued(peer), 20, 0.25), "backoff: the queue drains after it")
    got = [markers(r) for r in peer.requests()]
    check(got == [["first", "second"]] and peer.requests()[0]["t"] >= now / 1000 + 12,
          f"backoff: both go out together when it ends ({got})")


def run(hs, peers):
    _, token = hs.register("alice")
    failed_read(hs, token, peers["read"])
    failed_write(hs, token, peers["write"])
    failed_batch_delete(hs, token, peers["discard"], accepted=False)
    failed_batch_delete(hs, token, peers["receipt"], accepted=True)
    failed_room_receipt(hs, token, peers["rooms"])
    failed_empty_delete(hs, peers["empty"])
    queued_during_backoff(hs, token, peers["backoff"])
    failed_startup_scan(hs, token, peers["startup"])


if __name__ == "__main__":
    postgres_only("sequences and constraints added while the server runs make its storage fail")
    run_lab(["read", "write", "discard", "receipt", "rooms", "empty", "backoff", "startup"], run)
