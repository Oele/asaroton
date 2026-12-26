#!/usr/bin/env python3
"""A delayed push worker must skip a message already redacted when it reads it.

Pause the worker while it refreshes the pusher list, before it reads Bo's
message. Redact the message and let the worker continue. A later push on
the same queue tells us when we can check for an unwanted notification.

Usage: scripts/redactpushtest.py [--keep]
"""
import subprocess
import uuid
from contextlib import contextmanager
from urllib.parse import quote

from fedlab import BACKEND, DATABASE, check, database_url, postgres_only, query, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import CLASSIC, counts, request, snapshot


@contextmanager
def pause_refresh(hs):
    """Block reads of the disposable server's pushers until the transaction ends."""
    if BACKEND != "postgres":
        raise AssertionError("pausing the push worker takes a PostgreSQL table lock")
    if hs.database != DATABASE or not DATABASE.startswith("asaroton_fedlab_"):
        raise AssertionError("expected this lab's temporary database")
    locks = """
        SELECT 1 FROM pg_locks
        WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
          AND relation = 'pushers'::regclass
    """

    def blocked():
        return query(locks + " AND mode = 'AccessShareLock' AND NOT granted")

    cmd = ["psql", "-Xq", "-v", "ON_ERROR_STOP=1", database_url(hs.database)]
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True) as db:
        try:
            db.stdin.write("""
                BEGIN;
                SET LOCAL lock_timeout = '5s';
                SET LOCAL idle_in_transaction_session_timeout = '30s';
                LOCK TABLE pushers IN ACCESS EXCLUSIVE MODE;
            """)
            db.stdin.flush()
            if not wait_for(lambda: query(locks + " AND mode = 'AccessExclusiveLock' AND granted"), 7):
                raise AssertionError("could not pause the pusher refresh")
            yield blocked
        finally:
            # Closing the connection rolls back even if a request or assertion failed.
            try:
                db.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                db.kill()
                raise
        if db.returncode:
            raise AssertionError(f"psql exited with {db.returncode}")


def scenario(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    _, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")
    request(hs, "POST", path + "/join", {}, reader)
    # This rule matches the event type even when the content has been stripped.
    request(hs, "PUT", api + "/pushrules/global/override/messages", {
        "conditions": [{"kind": "event_match", "key": "type", "pattern": "m.room.message"}],
        "actions": ["notify"],
    }, reader)

    def set_pusher():
        request(hs, "POST", api + "/pushers/set", {
            "kind": "http", "app_id": "test.redact", "pushkey": "ada-key", "lang": "en",
            "app_display_name": "Test", "device_display_name": "Phone",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, reader)

    def send(body):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": body}, writer)["event_id"]

    def probe(body, expected):
        event = send(body)
        notice = wait_push(pushed, arrived, event)
        devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
        badge = notice["counts"]["unread"]
        check(notice["room_id"] == room and notice["sender"] == bo and notice["content"]["body"] == body
              and devices == [("test.redact", "ada-key")] and type(badge) is int and badge == expected,
              f"{body}: push badge {badge}, expected {expected}")
        data = snapshot(hs, reader, room, event, CLASSIC)
        actual = counts(data["unread_notifications"])
        check(actual == (expected, 0), f"{body}: classic counts {actual}, expected ({expected}, 0)")

    set_pusher()
    probe("before redaction", 1)
    # Setting the pusher again forces a refresh on the next room event.
    set_pusher()
    with pause_refresh(hs) as blocked:
        target = send("remove this")
        if not wait_for(blocked, 10):
            raise AssertionError("the worker did not wait for the pusher list")
        event = quote(target, safe="")
        url = f"{path}/redact/{event}/{uuid.uuid4().hex}"
        removal = request(hs, "PUT", url, {}, writer)["event_id"]
        data = request(hs, "GET", f"{path}/event/{event}", token=reader)
        cause = data.get("unsigned", {}).get("redacted_because", {})
        check(data["content"] == {} and cause.get("event_id") == removal and blocked(),
              "the message was redacted while the worker still waited for the pusher list")

    probe("after redaction", 2)
    with arrived:
        delivered = target in pushed
    check(not delivered, f"gateway received the redacted message: {delivered}, expected False")


if __name__ == "__main__":
    postgres_only("a table lock on pushers pauses the push worker")
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n',
            extra_config='[push]\nbadge = "messages"\n')
