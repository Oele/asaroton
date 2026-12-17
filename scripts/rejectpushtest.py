#!/usr/bin/env python3
"""A late gateway rejection must spare a pusher moved to another gateway.

Usage: scripts/rejectpushtest.py [--keep]
"""
import json
import queue
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler
from urllib.parse import quote

from fedlab import check, lab_http_server, run_lab, wait_for
from ownsendreadtest import request

APP, KEY = "test.reject", "key-of-bob"


@contextmanager
def gateway(reject, hold=None):
    seen = queue.Queue()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            notice = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["notification"]
            devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
            data = json.dumps({"rejected": [KEY] if reject() else []}).encode()
            seen.put((notice["event_id"], devices))
            if hold:
                hold()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with lab_http_server(Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/_matrix/push/v1/notify", seen
        finally:
            server.shutdown()
            worker.join()


def run(hs, peers):
    _, a = hs.register("alice")
    bob, b = hs.register("bob")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "private_chat", "invite": [bob]}, a)["room_id"]
    request(hs, "POST", api + "/join/" + quote(room, safe=""), {}, b)

    def register(url):
        request(hs, "POST", api + "/pushers/set", {
            "app_id": APP, "pushkey": KEY, "kind": "http", "app_display_name": "Test",
            "device_display_name": "Phone", "lang": "en", "data": {"url": url},
        }, b)

    def pushers():
        return [(p["app_id"], p["pushkey"], p["data"]["url"])
                for p in request(hs, "GET", api + "/pushers", token=b)["pushers"]]

    def send(txn):
        path = f"{api}/rooms/{quote(room, safe='')}/send/m.room.message/{txn}"
        return request(hs, "PUT", path, {"msgtype": "m.text", "body": txn}, a)["event_id"]

    def received(seen, event):
        try:
            return seen.get(timeout=5) == (event, [(APP, KEY)])
        except queue.Empty:
            return False

    release = threading.Event()
    expired = threading.Event()
    reject_current = threading.Event()

    def hold():
        if not release.wait(10):
            expired.set()

    with gateway(lambda: True, hold) as (first, old), gateway(reject_current.is_set) as (second, new):
        register(first)
        try:
            check(received(old, send("first")), "original gateway received the first message")
            register(second)
            check(pushers() == [(APP, KEY, second)], "only the gateway URL changed")
            queued = send("queued")
        finally:
            release.set()

        # Both endpoints share the same pusher queue. The next POST cannot
        # start until the worker has processed the original rejection.
        check(received(new, queued), "replacement gateway received the queued message")
        check(not expired.is_set(), "the original request stayed open until release")
        current = pushers() == [(APP, KEY, second)]
        check(current, "the old gateway's rejection spared the replacement registration")
        if not current:
            return
        reject_current.set()
        check(received(new, send("last")), "replacement gateway received a subsequent message")
        check(wait_for(lambda: pushers() == [], 5), "the current gateway's rejection removed the pusher")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
