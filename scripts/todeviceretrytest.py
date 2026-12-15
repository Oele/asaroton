#!/usr/bin/env python3
"""A completed sendToDevice transaction belongs to one sending device.

Alice's two devices use the same transaction ID. Each sends the same request
twice concurrently. Bob acknowledges both messages before the lab restarts.
After a new device joins Bob's account, retries must not repeat the wildcard
delivery to either device. A fresh transaction must still reach them both.

Usage: scripts/todeviceretrytest.py [--keep] (requires scripts/fedlab.py)
"""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from urllib.parse import quote

from fedlab import check, run_lab

API = "/_matrix/client/v3"
KIND = "m.test.retry"


def run(hs, peers):
    def request(method, path, token=None, body=None):
        status, response = hs.req(method, API + path, body, token)
        if status != 200:
            raise AssertionError(f"{method} {path} returned {status} ({response.get('errcode')})")
        return response

    def second_device(user, first):
        original = request("GET", "/account/whoami", first)
        login = request("POST", "/login", body={
            "type": "m.login.password", "identifier": {"type": "m.id.user", "user": user},
            "password": "pwpwpwpw",
        })
        assert login["user_id"] == original["user_id"] == user and login["device_id"] != original["device_id"]
        return login["access_token"]

    alice, a1 = hs.register("alice")
    a2 = second_device(alice, a1)
    bob, b1 = hs.register("bob")

    def send(token, marker, txn):
        request("PUT", f"/sendToDevice/{KIND}/{txn}", token, {"messages": {bob: {"*": {"marker": marker}}}})

    def sync(token, since, expected, description):
        path = "/sync?timeout=0" + ("&since=" + quote(since, safe="") if since else "")
        reply = request("GET", path, token)
        events = reply.get("to_device", {}).get("events", [])
        got = [(e["sender"], e["content"]["marker"]) for e in events if e["type"] == KIND]
        # Concurrent sends need not reach Bob in the same order on every run.
        check(sorted(got) == sorted((alice, marker) for marker in expected), f"{description} (received {got})")
        return reply["next_batch"]

    senders = [(a1, "first"), (a2, "second")]
    together = Barrier(4, timeout=10)

    def attempt(item):
        together.wait()
        send(*item, "shared")

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(attempt, senders * 2))
    cursor = sync(b1, None, ["first", "second"], "one message per sending device")
    cursor = sync(b1, cursor, [], "acknowledging the messages leaves no further copies")

    hs.stop()
    hs.start()
    b2 = second_device(bob, b1)
    for token, marker in reversed(senders):
        send(token, marker, "shared")
    send(a1, "new", "fresh")
    sync(b1, cursor, ["new"], "the original device receives only the fresh send")
    sync(b2, None, ["new"], "the new device receives only the fresh send")


if __name__ == "__main__":
    run_lab([], run)
