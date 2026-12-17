#!/usr/bin/env python3
"""A stalled push gateway must leave other devices' deliveries prompt and ordered.

Bob's gateway returns 503 once, then holds the retry open while Alice sends
five more messages. Carol must receive all six before we release Bob's retry.
Afterwards Bob's queue must drain in order.

Usage: scripts/pushlagtest.py [--keep]
"""
import json
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler
from urllib.parse import quote

from fedlab import check, lab_http_server, run_lab
from ownsendreadtest import request

MESSAGES = 6
PROMPT = 2.0


@contextmanager
def gateway(record):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            status = record(body["notification"])
            data = b'{"rejected":[]}'
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with lab_http_server(Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            worker.join()


def check_batch(label, deliveries, expected, key, room, sender):
    ids = [notice.get("event_id") for notice, _ in deliveries]
    detail = f"{len(ids)} requests in order" if ids == expected else f"expected {expected}, got {ids}"
    check(ids == expected, f"{label} delivery sequence, {detail}")
    correct = all(
        notice.get("room_id") == room and notice.get("sender") == sender
        and [(d.get("app_id"), d.get("pushkey")) for d in notice.get("devices", [])] == [("test.lag", key)]
        for notice, _ in deliveries
    )
    check(bool(deliveries) and correct, f"{label} received the right room, sender and device on every request")


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "private_chat", "invite": [bob, carol]}, a)["room_id"]
    for token in (b, c):
        request(hs, "POST", api + "/join/" + quote(room, safe=""), {}, token)

    def set_pusher(token, port, key):
        request(hs, "POST", api + "/pushers/set", {
            "app_id": "test.lag", "pushkey": key, "kind": "http", "app_display_name": "Test",
            "device_display_name": "Phone", "lang": "en",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, token)

    received = threading.Condition()
    release = threading.Event()
    expired = threading.Event()
    slow, fast = [], []

    def delayed(notice):
        with received:
            slow.append((notice, time.monotonic()))
            attempt = len(slow)
            received.notify_all()
        if attempt == 1:
            return 503
        # The server times out after 15 seconds. Do not hold the condition while waiting.
        if attempt == 2 and not release.wait(10):
            expired.set()
        return 200

    def prompt(notice):
        with received:
            fast.append((notice, time.monotonic()))
            received.notify_all()
        return 200

    sent, starts = [], []

    def send():
        i = len(sent)
        path = f"{api}/rooms/{quote(room, safe='')}/send/m.room.message/lag{i}"
        starts.append(time.monotonic())
        sent.append(request(hs, "PUT", path, {"msgtype": "m.text", "body": f"message {i}"}, a)["event_id"])

    with gateway(delayed) as bob_port, gateway(prompt) as carol_port:
        set_pusher(b, bob_port, "key-of-bob")
        set_pusher(c, carol_port, "key-of-carol")
        try:
            send()
            with received:
                if not received.wait_for(lambda: len(slow) >= 2, timeout=6):
                    raise AssertionError("Bob's gateway never received the retry")
                check_batch("Bob before the burst", slow, sent * 2, "key-of-bob", room, alice)
            for _ in range(MESSAGES - 1):
                send()
            if len(set(sent)) != MESSAGES:
                raise AssertionError("each send must return a distinct event ID")
            with received:
                ready = received.wait_for(lambda: len(fast) >= MESSAGES, timeout=4)
                check(ready and len(slow) == 2 and not expired.is_set(),
                      "Carol received all six messages while Bob's first retry was still waiting")
        finally:
            release.set()
        with received:
            received.wait_for(lambda: len(slow) >= MESSAGES + 1, timeout=6)

    check(not expired.is_set(), "the test released Bob's retry before the safety timeout")
    check_batch("Bob after release", slow, sent[:1] + sent, "key-of-bob", room, alice)
    check_batch("Carol", fast, sent, "key-of-carol", room, alice)
    delays = [arrival - start for (_, arrival), start in zip(fast, starts)]
    shown = ", ".join(f"{d:.3f}s" for d in delays)
    check(len(delays) == MESSAGES and all(0 <= d < PROMPT for d in delays),
          f"Carol received each message within {PROMPT}s of starting the send ({shown})")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
