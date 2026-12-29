#!/usr/bin/env python3
"""Sliding sync keeps the state that a client asks for once for a connection, and has a bound on it.

A connection remembers of each room which state it was asked with (`required_state`), to see when a
client asks for more. The rooms share what is the same. On a throwaway server, with Alice in twenty
rooms:

  1. On both endpoints, connections that ask for thousands of kinds of state in each room take
     little memory, and still bring what changes, once.
  2. They are saved small when the server stops, and go on after the restart, also when they change
     to asking for less, or for one more.
  3. A request that asks for more than the bound (1 MiB; each pattern counts for its text and 128
     bytes) is refused with 400, and its connection goes on.
  4. A client that asks for something else in each room, one after the other: past the same bound
     the connection forgets the rooms that the last answer did not cover, and such a room starts
     over when it is asked for again. With less it remembers them all.

With `--upgrade-from BINARY` the connections of 1 are made on a server of that (older) build, and go
on after the change to this one; the memory is not looked at then.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/ssaskedstatetest.py [--keep] [--upgrade-from BINARY]
"""
import os, sys, urllib.parse

from fedlab import check, run_lab

UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"
FILE = "sliding-sync-connections.json"
OLDER = sys.argv[sys.argv.index("--upgrade-from") + 1] if "--upgrade-from" in sys.argv else None
ROOMS, CONNECTIONS = 20, 4


def resident(hs):
    """What the server's own memory takes, in MiB, without files that are mapped."""
    with open(f"/proc/{hs.proc.pid}/status") as f:
        return next(int(line.split()[1]) for line in f if line.startswith("RssAnon")) // 1024


def kinds(whose, number):
    return [f"org.x.{whose}.{n:04}" for n in range(number)]


class Client:
    """One connection of Alice's, on one of the endpoints."""

    def __init__(self, hs, token, path, conn_id):
        self.hs, self.token, self.path, self.conn_id, self.pos = hs, token, path, conn_id, None

    def ask(self, listed=None, rooms=None):
        """Asks for these types of state in a list of all rooms, and in some rooms."""
        v4 = self.path == V4

        def wanted(types):
            state = {"include": [{"type": t, "state_key": ""} for t in types]} if v4 else [[t, ""] for t in types]
            return {"timeline_limit": 0, "required_state": state}

        body = {"conn_id": self.conn_id, "room_subscriptions": {room: wanted(types) for room, types in (rooms or {}).items()}}
        if listed is not None:
            body["lists"] = {"all": {**wanted(listed), **({} if v4 else {"ranges": [[0, 99]]})}}
        if v4 and self.pos:
            body["pos"] = self.pos
        query = f"?timeout=0&pos={urllib.parse.quote(self.pos)}" if self.pos and not v4 else ""
        return self.hs.req("POST", self.path + query, body, self.token)

    def sync(self, listed=None, rooms=None):
        st, r = self.ask(listed, rooms)
        assert st == 200, (st, r)
        self.pos = r["pos"]
        return r


def state(r):
    """{(room, type): content} of the state in an answer."""
    return {(room, e["type"]): e["content"] for room, data in r["rooms"].items() for e in data.get("required_state", [])}


def run(hs, peers):
    q = urllib.parse.quote
    if OLDER:
        hs.stop()
        hs.start(binary=OLDER)
    _, a = hs.register("alice")

    def put(room, kind, content):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/{kind}/", content, a)
        assert st == 200, r

    rooms = []
    for n in range(ROOMS):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"name": f"Room {n}"}, a)
        assert st == 200, r
        rooms.append(r["room_id"])
    one, two = rooms[:2]
    # An older build that writes much of this when it stops can take longer than it is given.
    many = kinds("asked", 1000 if OLDER else 4000)
    put(one, many[7], {"is": "first"})

    print("-- many kinds of state in each room")
    clients = [Client(hs, a, path, f"many-{n}") for path in (UNSTABLE, V4) for n in range(CONNECTIONS)]
    before = resident(hs)
    first = [client.sync(many) for client in clients]
    check(all(len(r["rooms"]) == ROOMS and state(r) == {(one, many[7]): {"is": "first"}} for r in first), "each connection gets the rooms with the state there is")
    check(not any(client.sync(many)["rooms"] for client in clients), "and nothing more after that")
    grew = resident(hs) - before
    if not OLDER:
        check(grew < 60, f"{len(clients)} connections with {ROOMS} rooms take little memory (+{grew} MiB)")
    put(two, many[8], {"is": "new"})
    check(all(state(client.sync(many)) == {(two, many[8]): {"is": "new"}} for client in clients), "what changes comes")
    check(not any(client.sync(many)["rooms"] for client in clients), "once")

    print("-- a restart")
    hs.stop()
    size = os.path.getsize(os.path.join(hs.work, "data", FILE)) / 1e6
    if not OLDER:
        check(size < 20, f"the connections are saved small ({size:.1f} MB)")
    put_after = {"is": "after the restart"}
    hs.start()
    put(two, many[8], put_after)
    answers = [client.ask(many) for client in clients]
    check(all(st == 200 for st, _ in answers), f"every connection goes on ({[st for st, _ in answers]})")
    check(all(st == 200 and state(r) == {(two, many[8]): put_after} for st, r in answers), "with what changed")
    for client in clients:
        client.sync(many)
    check(not any(client.sync(many[:100])["rooms"] for client in clients), "a client that asks for less gets nothing for it")
    r = [client.sync([*many[:100], "m.room.name"]) for client in clients]
    check(all({key[1] for key in state(x)} >= {"m.room.name"} and len(x["rooms"]) == ROOMS for x in r), "one that asks for one more gets that of every room")

    print("-- the bound")
    for client in (clients[0], clients[-1]):
        st, r = client.ask(kinds("asked", 9000))
        check(st == 400 and r["errcode"] == "M_INVALID_PARAM", f"too much is refused ({st}, {r.get('errcode')})")
        halves = {one: kinds("one", 4500), two: kinds("two", 4500)}
        st, r = client.ask([], halves)
        check(st == 400 and r["errcode"] == "M_INVALID_PARAM", f"also when it is spread over rooms ({st}, {r.get('errcode')})")
        st, r = client.ask([], dict.fromkeys(rooms, many[:1000]))
        check(st == 200, f"the same for every room counts once ({st})")
        client.pos = r.get("pos", client.pos)

    print("-- something else in each room")
    for path in (UNSTABLE, V4):
        for number, forgets in ((3000, True), (300, False)):
            client = Client(hs, a, path, f"each-{number}")
            for n in range(4):
                client.sync(rooms={rooms[n]: ["m.room.name", *kinds(f"room{n}", number)]})
            r = client.sync(rooms={rooms[0]: ["m.room.name", *kinds("room0", number)]})
            back = r["rooms"].get(rooms[0], {})
            check(back.get("initial", False) is forgets and bool(state(r)) is forgets,
                  f"{number} for each of four rooms: the first {'starts over' if forgets else 'is still known'} when it is back")


if __name__ == "__main__":
    run_lab(["mock"], run)
