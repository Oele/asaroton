#!/usr/bin/env python3
"""What is sent to the servers of a large room does not hold up a message in another room.

A room has members on very many servers that do not answer. While a message goes out to all of
them, somebody writes in a room with one server that does: each message is accepted at once, and
is at that server soon after. And a message in a room of two hundred servers that all answer is
with the last of them within a few seconds, also while other servers take a connection and do not
say anything.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/manyserverstest.py [--keep]
"""
import os, socket, threading, time
from types import SimpleNamespace
from urllib.parse import quote

from fedlab import BACKEND, Peer, base, changed, check, lab_http_server, query, run_lab, wait_for
from roomadminfedtest import API, ok, room_path

AWAY = int(os.environ.get("AWAY", "5000"))    # servers of the large room, of which none answers
HERE = 200                                    # servers of the usual room, which all answer
SILENT = 40                                   # servers that take a connection and say nothing
LONGER = lambda quiet: 2 + 10 * quiet         # seconds that it may take, by what it took before


def fill(room, owner, server, number):
    """Members of a room, one on each of `number` servers: `server` gives the name for `i`."""
    table, my = base("room_memberships"), BACKEND == "mysql"
    off, key, event = ("SET foreign_key_checks = 0, cte_max_recursion_depth = 100000; ", "room_pk", "event_pk") if my else ("", "room_id", "event_id")
    room = query(f"SELECT id FROM {base('rooms')} WHERE room_id = '{room}'")[0][0] if my else f"'{room}'"
    user = f"CONCAT('@one:', {server})" if my else f"'@one:' || {server}"
    of_event = f"{event} + i + 1000000 * {room}" if my else event
    changed(f"{off}INSERT INTO {table} ({key}, user_id, membership, {event}, sender, stream_ordering)"
            f" WITH RECURSIVE n (i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < {number - 1})"
            f" SELECT {key}, {user}, membership, {of_event}, sender, stream_ordering FROM n CROSS JOIN {table} m WHERE {key} = {room} AND user_id = '{owner}'")


def run(hs, peers):
    one, crowd = peers["one"], Peer("crowd", make_server=lambda handler: lab_http_server(handler, "0.0.0.0"))
    crowd.httpd.socket.listen(HERE)    # they all come at once
    silent, held = socket.create_server(("0.0.0.0", 0), backlog=SILENT), []
    threading.Thread(target=lambda: [held.append(silent.accept()) for _ in range(SILENT)], daemon=True).start()
    owner, a = hs.register("alice")
    large, usual, small, still = (ok(hs, "POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"}, a)["room_id"] for _ in range(4))
    one.join(hs.fed, small, "anna")
    hs.stop()
    divide = "/" if BACKEND != "mysql" else "DIV"
    part = lambda first, port: (f"CONCAT('127.{first}.', i {divide} 250, '.', i % 250 + 1, ':{port}')" if BACKEND == "mysql"
                                else f"'127.{first}.' || (i / 250) || '.' || (i % 250 + 1) || ':{port}'")
    fill(large, owner, part(9, 1), AWAY)
    fill(usual, owner, part(8, crowd.port), HERE)
    fill(still, owner, part(10, silent.getsockname()[1]), SILENT)
    hs.peers += [SimpleNamespace(name=f"127.8.{i // 250}.{i % 250 + 1}:{crowd.port}") for i in range(HERE)]
    hs.start()

    def say(room, body):
        start = time.monotonic()
        ok(hs, "PUT", f"{room_path(room)}/send/m.room.message/{quote(body)}", {"msgtype": "m.text", "body": body}, a)
        return time.monotonic() - start

    def arrives(body, peer=one, copies=1):
        """When a message is with the server, or with all of them."""
        came = lambda: sorted(t["t"] for t in list(peer.received) if body.encode() in t["raw"])
        wait_for(lambda: len(came()) >= copies, 60)
        return came()[copies - 1] if len(came()) >= copies else float("inf")

    def talk(name, goes_on):
        """Writes in the small room, for as long as `goes_on`: how long it takes until a message is
        accepted, and until it is with the server there."""
        accepted, sent = [], []
        while goes_on(len(sent)):
            sent.append(time.time())
            accepted.append(say(small, f"{name} {len(sent)}."))
            time.sleep(0.1)
        return max(accepted), max(arrives(f"{name} {i}.") - at for i, at in enumerate(sent, 1)), len(sent)

    def tried():
        return int(query(f"SELECT count(*) FROM {base('federation_destinations')} WHERE failure_ts IS NOT NULL AND destination LIKE '127.9.%'")[0][0])

    def to_all(room, body, copies):
        start = time.time()
        say(room, body)
        return arrives(body, crowd, copies) - start

    print("-- a room with two hundred servers")
    talk("first", lambda n: n < 1)
    took, again = to_all(usual, "usual one", HERE), to_all(usual, "usual two", HERE)
    check(max(took, again) < 10, f"a message is with all of them after {took:.2f} s, and the next after {again:.2f} s")

    print(f"-- while {SILENT} servers say nothing")
    say(still, "to the silent ones")
    check(wait_for(lambda: len(held) == SILENT, 20), f"all of them have a connection ({len(held)})")
    took = to_all(usual, "usual three", HERE)
    check(took < 10, f"a message is with all of the others after {took:.2f} s")

    print(f"-- a room with {AWAY} servers that do not answer")
    accepted, there, _ = talk("quiet", lambda n: n < 10)
    longest, latest = LONGER(accepted), LONGER(there)
    print(f"     before: a message in another room is accepted within {accepted:.2f} s, and there within {there:.2f} s (load {os.getloadavg()[0]:.0f})")
    start = time.monotonic()
    say(large, "to all")
    accepted, there, sent = talk("busy", lambda n: n < 5 or tried() < AWAY and time.monotonic() - start < 120)
    print(f"     {tried()} servers tried in {time.monotonic() - start:.1f} s; {sent} messages meanwhile (load {os.getloadavg()[0]:.0f})")
    check(tried() == AWAY, "all of them are tried")
    check(accepted < longest, f"a message in another room is accepted within {accepted:.2f} s (at most {longest:.2f})")
    check(there < latest, f"and is with the server there within {there:.2f} s (at most {latest:.2f})")


run_lab(["one"], run, 'allowed_internal_ranges = ["127.0.0.0/8"]')
