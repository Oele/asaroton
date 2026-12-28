#!/usr/bin/env python3
"""Notifications outlast a push gateway, or a database, that is away for a while.

Alice writes to Bob and Carol, who have a phone each, at a gateway of their own.

  1. Bob's gateway answers 503 for ten seconds, or takes no connections at all. What Alice writes
     meanwhile reaches him afterwards: once, in order, without what he read on another device. The
     gateway is asked with growing pauses, and Carol gets everything at once.
  2. A gateway that asks for a pause with Retry-After gets it.
  3. One that answers and does not want a notification gets it three times, and then the next one.
  4. The server is restarted while Bob's gateway is away for longer than a few seconds: the next
     process sends what waited, once.
  5. An error of the database for one recipient does not take the notification from the others: a
     pusher that cannot be read (SQLite). And a database that is away for some seconds while the
     recipients are looked through (PostgreSQL) delays the notifications, and loses none.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/pushoutagetest.py [--keep]
"""
import json
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote

from fedlab import ADMIN_DB, BACKEND, changed, check, database_url, lab_http_server, psql, query, run_lab, wait_for
from ownsendreadtest import request

API = "/_matrix/client/v3"


class Phone:
    """A push gateway for one user: what it got when, and what it answers."""

    def __init__(self):
        self.arrived = threading.Condition()
        self.asked, self.taken = [], []
        self.answer = (200, {})
        self.port = None
        self.listen()

    def listen(self):
        phone = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                event = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["notification"].get("event_id")
                with phone.arrived:
                    status, headers = phone.answer
                    phone.asked.append((time.monotonic(), event))
                    if status == 200:
                        phone.taken.append(event)
                    phone.arrived.notify_all()
                self.send_response(status)
                for name, value in {"Content-Length": "2", **headers}.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(b"{}")

        address = ("127.0.0.1", self.port)
        self.server = ThreadingHTTPServer(address, Handler) if self.port else lab_http_server(Handler)
        self.port = self.server.server_port
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def gets(self, expected, timeout=10):
        """Whether it has taken exactly these when no more come."""
        with self.arrived:
            self.arrived.wait_for(lambda: len(self.taken) >= len(expected), timeout)
            self.arrived.wait_for(lambda: len(self.taken) > len(expected), 1)
            return self.taken == expected


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    room = request(hs, "POST", API + "/createRoom", {"preset": "private_chat", "invite": [bob, carol]}, a)["room_id"]
    path = f"{API}/rooms/{quote(room, safe='')}"
    for token in (b, c):
        request(hs, "POST", path + "/join", {}, token)
    bobs, carols = Phone(), Phone()

    def set_pusher(token, name, phone):
        request(hs, "POST", API + "/pushers/set", {
            "app_id": "test.outage", "pushkey": f"key of {name}", "kind": "http", "app_display_name": "Test",
            "device_display_name": "Phone", "lang": "en",
            "data": {"url": f"http://127.0.0.1:{phone.port}/_matrix/push/v1/notify"},
        }, token)

    count = 0

    def send():
        nonlocal count
        count += 1
        return request(hs, "PUT", f"{path}/send/m.room.message/outage{count}", {"msgtype": "m.text", "body": f"message {count}"}, a)["event_id"]

    set_pusher(b, "bob", bobs)
    set_pusher(c, "carol", carols)
    sent = [send()]
    check(bobs.gets(sent) and carols.gets(sent), "both phones ring")

    print("-- a gateway that is away")
    before, began = len(bobs.asked), time.monotonic()
    bobs.answer = (503, {})
    first, read, last = send(), send(), send()
    sent += [first, read, last]
    check(carols.gets(sent, 3), "Carol is told at once")
    request(hs, "POST", f"{path}/receipt/m.read/{quote(first, safe='')}", {}, b)
    time.sleep(9 - (time.monotonic() - began))
    tries = [round(at - began) for at, event in bobs.asked[before:] if event == first]
    check(1 <= len(tries) <= 4, f"Bob's gateway is asked with growing pauses (after {tries} s)")
    bobs.answer = (200, {})
    check(bobs.gets(sent[:1] + [read, last]), f"when it is back it gets what Bob did not read meanwhile, once and in order ({len(bobs.taken) - 1})")

    print("-- a gateway that takes no connections")
    of_bob = list(bobs.taken)
    bobs.close()
    waiting = [send(), send()]
    time.sleep(9)
    bobs.listen()
    check(bobs.gets(of_bob + waiting), f"gets them when it is back ({len(bobs.taken) - len(of_bob)} of {len(waiting)})")
    of_bob += waiting

    print("-- a gateway that asks for a pause")
    before = len(bobs.asked)
    bobs.answer = (429, {"Retry-After": "5"})
    of_bob.append(send())
    wait_for(lambda: len(bobs.asked) > before, 5)
    bobs.answer = (200, {})
    check(bobs.gets(of_bob), "gets the notification after it")
    pause = bobs.asked[before + 1][0] - bobs.asked[before][0]
    check(5 <= pause < 7, f"which is {pause:.1f} s")

    print("-- a gateway that does not want one")
    before = len(bobs.asked)
    bobs.answer = (400, {})
    unwanted = send()
    wait_for(lambda: len(bobs.asked) >= before + 3, 10)
    bobs.answer = (200, {})
    of_bob.append(send())
    check(bobs.gets(of_bob), "gets the next")
    tries = [event for _, event in bobs.asked[before:]]
    check(tries == [unwanted] * 3 + of_bob[-1:], f"after three attempts ({tries.count(unwanted)})")

    print("-- a restart while the gateway is away")
    bobs.answer = (503, {})
    waiting = [send(), send()]
    time.sleep(9)
    began = time.monotonic()
    hs.stop()
    check(time.monotonic() - began < 2, f"the stop does not wait for it ({time.monotonic() - began:.1f} s)")
    of_carol = list(carols.taken)
    hs.start()
    wait_for(lambda: bobs.asked[-1][0] > began, 10)
    bobs.answer = (200, {})
    of_bob += waiting
    check(bobs.gets(of_bob), f"the next process sends what waited ({len(bobs.taken) - len(of_bob) + 2} of 2)")
    check(carols.gets(of_carol), f"and Carol nothing again ({len(carols.taken) - len(of_carol)})")

    if BACKEND == "sqlite":
        print("-- a pusher that cannot be read")
        changed("UPDATE pushers SET app_display_name = CAST(x'ff' AS TEXT) WHERE pushkey = 'key of bob'")
        of_carol.append(send())
        check(carols.gets(of_carol), "the other recipient is told all the same")
        changed("UPDATE pushers SET app_display_name = 'Test' WHERE pushkey = 'key of bob'")
        last = send()
        of_carol.append(last)
        check(bobs.gets(of_bob + [last]) and carols.gets(of_carol), "and both when it can be read again")

    if BACKEND == "postgres":
        print("-- a database that is away")
        last = send()
        of_bob.append(last)
        of_carol.append(last)
        check(bobs.gets(of_bob) and carols.gets(of_carol), "both phones ring")
        with subprocess.Popen(["psql", "-Xq", database_url(hs.database)], stdin=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True) as lock:
            lock.stdin.write("BEGIN; LOCK TABLE pushers IN ACCESS EXCLUSIVE MODE;\n")
            lock.stdin.flush()
            held = "SELECT 1 FROM pg_locks WHERE relation = 'pushers'::regclass AND "
            assert wait_for(lambda: query(held + "mode = 'AccessExclusiveLock' AND granted"), 5)
            last = send()
            assert wait_for(lambda: query(held + "NOT granted"), 5), "nobody reads the pushers"
            psql(f"ALTER DATABASE {hs.database} ALLOW_CONNECTIONS false")
            psql(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{hs.database}'")
            lock.stdin.close()
        time.sleep(6)
        psql(f"ALTER DATABASE {hs.database} ALLOW_CONNECTIONS true")
        of_bob.append(last)
        of_carol.append(last)
        check(bobs.gets(of_bob, 15) and carols.gets(of_carol, 15), "both are told when it is back, once")


if __name__ == "__main__":
    run_lab([], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.0/8"]\n')
