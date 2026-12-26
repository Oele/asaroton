#!/usr/bin/env python3
"""A push that is still to be made when the server stops is made: by the server that stops, within
its time, or by the next one; and none is made twice (but for the last second before a crash).

Alice writes to Bob and Carol. Bob's gateway works, but takes a third of a second for each push.
Carol's answers 503 for as long as it is down.

  1. The server is told to stop while Bob's pushes wait: it makes them all before it ends, without
     taking noticeably longer. The next server repeats none.
  2. Carol's gateway is down when the server stops. The stop does not wait for it, and the next
     server sends her what was left, once: without what she read meanwhile on another device, and
     without what is more than ten minutes old. Bob gets nothing again.
  3. The server is killed (nothing is saved at the end) while Carol's gateway is down, and once
     right after a message was answered. The next server makes those pushes too, and does not
     repeat Bob's of more than a second before.
  4. Without the file that says how far the pushes were, the server goes on from now, as on a first
     start.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/pushrestarttest.py [--keep]
"""
import os, threading, time
from urllib.parse import quote

from fedlab import base, changed, check, run_lab
from ownsendreadtest import request
from pushlagtest import gateway

API = "/_matrix/client/v3"
FILE = "push-progress.json"


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    room = request(hs, "POST", API + "/createRoom", {"preset": "private_chat", "invite": [bob, carol]}, a)["room_id"]
    for token in (b, c):
        request(hs, "POST", f"{API}/join/{quote(room, safe='')}", {}, token)
    saved = os.path.join(hs.work, "data", FILE)
    arrived = threading.Condition()
    down = threading.Event()
    at_bob, at_carol = [], []   # the event IDs that the gateways took
    refused = []                # and those that Carol's did not

    def bobs(notice):
        time.sleep(0.3)
        with arrived:
            at_bob.append(notice["event_id"])
            arrived.notify_all()
        return 200

    def carols(notice):
        with arrived:
            (refused if down.is_set() else at_carol).append(notice["event_id"])
            arrived.notify_all()
        return 503 if down.is_set() else 200

    def set_pusher(token, port, key):
        request(hs, "POST", API + "/pushers/set", {
            "app_id": "test.restart", "pushkey": key, "kind": "http", "app_display_name": "Test",
            "device_display_name": "Phone", "lang": "en",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, token)

    count = 0

    def send(n):
        nonlocal count
        out = []
        for _ in range(n):
            path = f"{API}/rooms/{quote(room, safe='')}/send/m.room.message/restart{count}"
            out.append(request(hs, "PUT", path, {"msgtype": "m.text", "body": f"message {count}"}, a)["event_id"])
            count += 1
        return out

    def reaches(where, expected, timeout=10):
        """Whether the gateway gets to exactly these pushes, and stays there."""
        with arrived:
            arrived.wait_for(lambda: len(where) >= len(expected), timeout)
            arrived.wait_for(lambda: len(where) > len(expected), 1.5)
            return where == expected

    def stop():
        began = time.monotonic()
        hs.stop()
        return time.monotonic() - began

    def crash():
        hs.proc.kill()
        hs.proc.wait()
        hs.proc = None

    with gateway(bobs) as bob_port, gateway(carols) as carol_port:
        set_pusher(b, bob_port, "key-of-bob")
        set_pusher(c, carol_port, "key-of-carol")

        print("-- a stop while pushes wait")
        sent = send(5)
        took = stop()
        check(at_bob == sent, f"the pushes were made before the server ended ({len(at_bob)} of {len(sent)})")
        check(took < 3, f"which took it {took:.1f} s")
        check(os.path.exists(saved) and os.stat(saved).st_mode & 0o777 == 0o600, "how far they are was saved, for the server's user only")
        hs.start()
        check(reaches(at_bob, sent) and at_carol == sent, f"the next server repeats none ({len(at_bob)}, {len(at_carol)})")

        print("-- a stop while a gateway is down")
        down.set()
        old, read, unread = left = send(3)
        with arrived:
            arrived.wait_for(lambda: at_bob == sent + left and refused, 10)
        # Carol reads the second message on another device. The first gets too old.
        request(hs, "POST", f"{API}/rooms/{quote(room, safe='')}/receipt/m.read/{quote(read, safe='')}", {}, c)
        last = send(1)
        with arrived:
            arrived.wait_for(lambda: at_bob == sent + left + last, 10)
        sent += left + last
        took = stop()
        check(took < 2, f"the stop does not wait for it ({took:.1f} s)")
        check(at_carol == sent[:5] and set(refused) == {old}, f"she got none of them; only the first was tried ({len(refused)} times)")
        down.clear()
        hs.start()
        check(reaches(at_carol, sent[:5] + [unread] + last), f"the next server sends her what she did not read, once ({len(at_carol) - 5} pushes)")
        check(at_bob == sent, f"and Bob gets nothing again ({len(at_bob)} of {len(sent)})")

        print("-- an old message")
        down.set()
        old, fresh = send(2)
        sent += [old, fresh]
        with arrived:
            arrived.wait_for(lambda: at_bob == sent and old in refused, 10)
        stop()
        moved = changed(f"UPDATE {base('events')} SET received_ts = received_ts - 660000 WHERE event_id = '{old}'")
        assert moved == 1, moved
        down.clear()
        had = list(at_carol)
        hs.start()
        check(reaches(at_carol, had + [fresh]), f"what came eleven minutes ago is not pushed any more ({len(at_carol) - len(had)} pushes)")

        print("-- a crash")
        down.set()
        waiting = send(2)
        sent += waiting
        with arrived:
            arrived.wait_for(lambda: at_bob == sent and waiting[0] in refused, 10)
        time.sleep(1.5)     # the running server saves how far it is once a second
        crash()
        down.clear()
        had = list(at_carol)
        hs.start()
        check(reaches(at_carol, had + waiting), f"after a crash the next server sends Carol what waited ({len(at_carol) - len(had)} of {len(waiting)})")
        check(at_bob == sent, f"and Bob nothing again ({len(at_bob)} of {len(sent)})")
        time.sleep(1.5)
        had = len(at_bob)
        sent += send(1)
        crash()
        # Bob's gateway may have had the push in hand: then it can come twice.
        with arrived:
            arrived.wait_for(lambda: sent[-1] in at_bob[had:], 0.5)
        hs.start()
        with arrived:
            arrived.wait_for(lambda: sent[-1] in at_bob and sent[-1] in at_carol, 10)
            time.sleep(1)
            check(sent[-1] in at_carol and set(at_bob[had:]) == {sent[-1]}, "a message answered right before a crash is pushed, and nothing older")

        print("-- without the file")
        time.sleep(1.5)
        crash()
        os.remove(saved)
        had = (list(at_bob), list(at_carol))
        hs.start()
        fresh = send(1)
        check(reaches(at_bob, had[0] + fresh) and at_carol == had[1] + fresh, f"only a new message is pushed ({len(at_bob) - len(had[0])}, {len(at_carol) - len(had[1])})")
        check(len(hs.log_lines("looking for the pushes that the previous process left")) >= 3, "the log says when a server goes on with what was left")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
