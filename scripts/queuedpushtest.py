#!/usr/bin/env python3
"""Moving a pusher must cancel its pending retry and queued notifications.

Usage: scripts/queuedpushtest.py [--keep]
"""
import threading
import time
from functools import partial
from urllib.parse import quote

from fedlab import check, run_lab
from ownsendreadtest import request
from pushlagtest import check_batch, gateway


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "private_chat", "invite": [bob]}, a)["room_id"]
    request(hs, "POST", api + "/join/" + quote(room, safe=""), {}, b)

    def register(key, port):
        request(hs, "POST", api + "/pushers/set", {
            "app_id": "test.lag", "pushkey": key, "kind": "http", "app_display_name": "Test",
            "device_display_name": key, "lang": "en",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, b)

    def send(txn):
        path = f"{api}/rooms/{quote(room, safe='')}/send/m.room.message/{txn}"
        return request(hs, "PUT", path, {"msgtype": "m.text", "body": txn}, a)["event_id"]

    received = threading.Condition()
    release = threading.Event()
    expired = threading.Event()
    old, new, witness = [], [], []

    def record(log, notice):
        with received:
            log.append((notice, time.monotonic()))
            hold = log is old and len(log) == 1
            received.notify_all()
        if hold:
            if not release.wait(10):
                expired.set()
            return 503
        return 200

    def ids(log):
        return [notice.get("event_id") for notice, _ in log]

    with (gateway(partial(record, old)) as original,
          gateway(partial(record, new)) as replacement,
          gateway(partial(record, witness)) as observer):
        register("phone", original)
        register("witness", observer)
        try:
            first = send("first")
            with received:
                if not received.wait_for(lambda: first in ids(old), timeout=5):
                    raise AssertionError("the original gateway never received the first message")
            queued = send("queued")
            # The worker selects both of Bob's pushers together for each event.
            with received:
                ready = received.wait_for(lambda: ids(witness) == [first, queued], timeout=5)
                check(ready and ids(old) == [first], "the witness saw both messages while the first POST was open")
                if not ready:
                    return
            register("phone", replacement)
            fresh = send("fresh")
        finally:
            release.set()

        # Both URLs share one queue. Delivery of fresh settles all earlier attempts.
        with received:
            received.wait_for(lambda: fresh in ids(new) and fresh in ids(witness), timeout=6)

    check(not expired.is_set(), "the original request stayed open until release")
    check_batch("Original gateway", old, [first], "phone", room, alice)
    check_batch("Replacement gateway", new, [fresh], "phone", room, alice)
    check_batch("Witness", witness, [first, queued, fresh], "witness", room, alice)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
