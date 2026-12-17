#!/usr/bin/env python3
"""Moving a pusher or redacting messages must stop obsolete retries and queued pushes.

Usage: scripts/queuedpushtest.py [--keep]
"""
import threading
import time
from contextlib import nullcontext
from functools import partial
from urllib.parse import quote

from fedlab import check, run_lab
from ownsendreadtest import request
from pushlagtest import check_batch, gateway


def run(hs, peers):
    exercise(hs, redact=False)
    exercise(hs, redact=True)


def exercise(hs, *, redact):
    sender, writer = hs.register("carol" if redact else "alice")
    recipient, reader = hs.register("dave" if redact else "bob")
    phone, second = ("redact-phone", "redact-witness") if redact else ("phone", "witness")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "private_chat", "invite": [recipient]}, writer)["room_id"]
    request(hs, "POST", api + "/join/" + quote(room, safe=""), {}, reader)
    path = f"{api}/rooms/{quote(room, safe='')}"

    def register(key, port):
        request(hs, "POST", api + "/pushers/set", {
            "app_id": "test.lag", "pushkey": key, "kind": "http", "app_display_name": "Test",
            "device_display_name": key, "lang": "en",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, reader)

    def send(txn):
        url = f"{path}/send/m.room.message/{txn}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": txn}, writer)["event_id"]

    received = threading.Condition()
    release = threading.Event()
    expired = threading.Event()
    old, new, witness = [], [], []
    removals = set()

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
          (nullcontext() if redact else gateway(partial(record, new))) as replacement,
          gateway(partial(record, witness)) as observer):
        register(phone, original)
        register(second, observer)
        try:
            first = send("first")
            with received:
                if not received.wait_for(lambda: first in ids(old), timeout=5):
                    raise AssertionError("the original gateway never received the first message")
            queued = send("queued")
            # The worker selects both pushers together for each event.
            with received:
                ready = received.wait_for(lambda: ids(witness) == [first, queued], timeout=5)
                label = "the redaction witness" if redact else "the witness"
                check(ready and ids(old) == [first] and not expired.is_set(),
                      f"{label} saw both messages while the first POST was open")
                if not ready:
                    return
                if redact:
                    check([n.get("content", {}).get("body") for n, _ in witness] == ["first", "queued"],
                          "the witness received both original bodies before redaction")
            if redact:
                for name, event in (("first", first), ("queued", queued)):
                    target = quote(event, safe="")
                    url = f"{path}/redact/{target}/remove-{name}"
                    removal = request(hs, "PUT", url, {}, writer)["event_id"]
                    removals.add(removal)
                    data = request(hs, "GET", f"{path}/event/{target}", token=reader)
                    cause = data.get("unsigned", {}).get("redacted_because", {})
                    check(data.get("content") == {} and cause.get("event_id") == removal and not expired.is_set(),
                          f"the {name} message was redacted before the gateway returned 503")
            else:
                register(phone, replacement)
            fresh = send("fresh")
        finally:
            release.set()

        # A fresh delivery on the same queue settles all earlier attempts.
        destination = old if redact else new
        with received:
            received.wait_for(lambda: fresh in ids(destination) and fresh in ids(witness), timeout=6)

    if redact:
        # The redactions themselves are separate events with their own push rules.
        def messages(log):
            return [(n, at) for n, at in log if n.get("event_id") not in removals]

        check(not expired.is_set(), "the redaction gateway stayed open until release")
        check_batch("Redaction gateway", messages(old), [first, fresh], phone, room, sender)
        check_batch("Redaction witness", messages(witness), [first, queued, fresh], second, room, sender)
    else:
        check(not expired.is_set(), "the original request stayed open until release")
        check_batch("Original gateway", old, [first], phone, room, sender)
        check_batch("Replacement gateway", new, [fresh], phone, room, sender)
        check_batch("Witness", witness, [first, queued, fresh], second, room, sender)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
