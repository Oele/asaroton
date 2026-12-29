#!/usr/bin/env python3
"""Sliding sync reads few members of a large room when it needs few of them.

Alice is in a room with a few hundred members of another server. On both sliding sync endpoints:

  1. Where members are loaded lazily or named, no statement reads as many rows as there are
     members: a room that is new to a connection, a request that asks for more state than before,
     also right after a restart, and a room that Alice left.
  2. What such a request brings is exactly what a new connection gets beyond what was given, with
     what changed since; and nothing after that.
  3. A request for all members brings them all.

With `--upgrade-from BINARY` a server of that (older) build is asked the same things in the same
rooms first. The answers have to be the same.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/ssfewmemberstest.py [--keep] [--upgrade-from BINARY]
"""
import json, os, re, sys, uuid
from urllib.parse import quote

os.environ["RUST_LOG"] = "info,sqlx::query=debug"

from fedlab import check, run_lab, wait_for

UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"
OLDER = sys.argv[sys.argv.index("--upgrade-from") + 1] if "--upgrade-from" in sys.argv else None
SIZE = 260
MEMBER = "m.room.member"
# What is asked for: patterns as the unstable endpoint has them.
FEW = [["m.room.name", ""], ["m.room.topic", ""]]
LAZY = [*FEW, [MEMBER, "$LAZY"], [MEMBER, "$ME"]]
# Each a request, and what is asked for after it on the same connection.
MORE = {
    "lazy members, then a type": (LAZY, [*LAZY, ["m.room.join_rules", ""]]),
    "lazy members, then a kind with many keys": (LAZY, [*LAZY, ["org.x.kind", "*"]]),
    "lazy members, then somebody by name": (LAZY, [*LAZY, [MEMBER, "{u7}"]]),
    "no members, then lazily": (FEW, LAZY),
    "one thing, then something else": ([[MEMBER, "$ME"]], FEW),
}
ALL = {
    "lazy members, then all": (LAZY, [*LAZY, [MEMBER, "*"]]),
    "all members, then few": ([[MEMBER, "*"]], LAZY),
    "one type, then everything": (FEW, [["*", "*"]]),
}


class Client:
    """One connection with one room."""

    def __init__(self, hs, token, path, room):
        self.hs, self.token, self.path, self.room = hs, token, path, room
        self.conn_id, self.pos = uuid.uuid4().hex, None

    def sync(self, asked, limit=2):
        """The room's part of the next answer."""
        v4 = self.path == V4
        body, query = {"conn_id": self.conn_id}, "?timeout=0"
        if v4:
            lazy = [MEMBER, "$LAZY"] in asked
            patterns = [{**({} if kind == "*" else {"type": kind}), **({} if key == "*" else {"state_key": key})}
                        for kind, key in asked if key != "$LAZY"]
            asked = {"include": patterns, "lazy_members": lazy}
            body.update({"pos": self.pos} if self.pos else {})
        else:
            query += f"&pos={quote(self.pos)}" if self.pos else ""
        body["room_subscriptions"] = {self.room: {"timeline_limit": limit, "required_state": asked}}
        st, r = self.hs.req("POST", self.path + query, body, self.token)
        assert st == 200, (st, r)
        self.pos = r["pos"]
        return r["rooms"].get(self.room, {})


def state(room):
    """{(type, state key): event ID} of an answer; None for what is gone."""
    return {(e["type"], e["state_key"]): e.get("event_id") for e in room.get("required_state", [])}


def run(hs, peers):
    peer = peers["peer"]
    if OLDER:
        hs.stop()
        hs.start(binary=OLDER)
    (alice, a), (bob, b), (carol, c) = (hs.register(name) for name in ("alice", "bob", "carol"))
    u7 = f"@u7:{peer.name}"

    def ok(token, method, path, body=None):
        st, r = hs.req(method, f"/_matrix/client/v3/{path}", body, token)
        assert st == 200, (path, st, r)
        return r

    def put(token, room, kind, key, content):
        ok(token, "PUT", f"rooms/{quote(room)}/state/{kind}/{quote(key)}", content)

    def large():
        room = ok(a, "POST", "createRoom", {"preset": "public_chat", "room_version": "11", "name": "Large"})["room_id"]
        for n in range(SIZE):
            peer.join(hs.fed, room, f"u{n}")
        for token in (b, c):
            ok(token, "POST", f"join/{quote(room)}", {})
        for n in range(20):
            put(a, room, "org.x.kind", f"key {n}", {"n": n})
        members = lambda: len(ok(a, "GET", f"rooms/{quote(room)}/joined_members")["joined"])
        assert wait_for(lambda: members() == SIZE + 3, 20)
        return room

    room, was_in = large(), large()

    def start(where=None):
        """The same newest events and state, whatever came before."""
        where = where or room
        put(a, where, "m.room.topic", "", {"topic": "at first"})
        for token, text in ((c, "Carol speaks"), (a, "Alice speaks"), (b, "Bob speaks")):
            hs.message(token, where, text)

    def between():
        """State that changes, and somebody new who speaks."""
        put(a, room, "m.room.topic", "", {"topic": "later"})
        ok(a, "POST", f"rooms/{quote(room)}/kick", {"user_id": u7})
        peer.join(hs.fed, room, "u7")
        hs.message(c, room, "Carol speaks again")

    def patterns(asked):
        return [[alice if key == "$ME" and path == V4 else key.format(u7=u7), kind][::-1] for kind, key in asked]

    def few(what, ask, of="current_state_events|state_groups"):
        """What `ask` returns; no statement about the state (`of`) meanwhile may have read a row for each member."""
        before = len(hs.log_lines("rows_returned="))
        answer = ask()
        lines = [line for line in hs.log_lines("rows_returned=")[before:] if re.search(of, line)]
        most = max((int(re.search(r"rows_returned=(\d+)", line)[1]) for line in lines), default=0)
        if not OLDER:
            check(most < SIZE, f"{what}: no statement reads all {SIZE} members (most rows: {most})")
        return answer

    def shown(answer):
        """What is the same for a client, whichever events it was made of."""
        events = lambda of: [[e["type"], e.get("state_key"), e.get("content")] for e in answer.get(of, [])]
        rest = {k: v for k, v in answer.items() if k in ("name", "initial", "limited", "joined_count", "invited_count", "num_live", "heroes")}
        return json.dumps([sorted(events("required_state"), key=str), events("timeline"), rest], sort_keys=True)

    seen = {}
    for build in (["the older build", "this build"] if OLDER else ["this build"]):
        if OLDER and build == "this build":
            hs.stop()
            hs.start()
        answers = seen.setdefault(build, {})
        for path in (UNSTABLE, V4):
            name = "v4" if path == V4 else "unstable"
            for what, (first, then) in {**MORE, **ALL}.items():
                first, then = patterns(first), patterns(then)
                bounded = few if what in MORE else lambda _, ask: ask()
                for changes in (False, True):
                    print(f"-- {build}, {name}: {what}{', with changes' if changes else ''}")
                    start()
                    client = Client(hs, a, path, room)
                    one = bounded("the first request", lambda: client.sync(first))
                    if changes:
                        between()
                    two = bounded("the second", lambda: client.sync(then))
                    three = client.sync(then)
                    fresh = bounded("a new connection", lambda: Client(hs, a, path, room).sync(then))
                    given, got, there = state(one), state(two), state(fresh)
                    had = {key: event for key, event in given.items() if key in there}
                    if what == "no members, then lazily":
                        # Who spoke before that is on the timeline of the new connection alone.
                        spoke = {e["sender"] for e in fresh["timeline"]} - {e["sender"] for e in two.get("timeline", [])} - {alice}
                        there = {key: event for key, event in there.items() if key[0] != MEMBER or key[1] not in spoke}
                    check(got.items() <= there.items() | ({(MEMBER, u7): got.get((MEMBER, u7))}.items() if changes else set()),
                          f"what comes is in the room and asked for ({len(got)} of {len(there)})")
                    check(not got.items() & given.items(), "nothing of it was given before")
                    check({**had, **got}.items() >= there.items(), "and with that the client has all it asks for")
                    check(not three.get("required_state"), "after which nothing comes")
                    if what in ALL and what != "all members, then few":
                        check(sum(kind == MEMBER for kind, _ in there) == SIZE + 3, "all members are among it")
                    answers[(name, what, changes)] = [shown(x) for x in (one, two, fresh)]

    if OLDER:
        print("-- the older build and this one")
        old, new = seen["the older build"], seen["this build"]
        for key in new:
            check(old[key] == new[key], f"the same answers: {key}")
        return

    print("-- a restart")
    for path in (UNSTABLE, V4):
        start()
        client = Client(hs, a, path, room)
        client.sync(patterns(LAZY))
        hs.stop()
        put_later = [*LAZY, ["org.x.kind", "*"], [MEMBER, "{u7}"]]
        hs.start()
        put(a, room, "org.x.kind", "key 0", {"n": "new"})
        got = state(few("more state is asked for", lambda: client.sync(patterns(put_later))))
        kinds = sorted(kind for kind, _ in got)
        check(kinds == [MEMBER] + ["org.x.kind"] * 20, f"it comes, and nothing that was given ({len(kinds)})")

    print("-- a room that Alice left")
    start(was_in)
    clients = {path: Client(hs, a, path, was_in) for path in (UNSTABLE, V4)}
    for path, client in clients.items():
        client.sync(patterns(FEW))
    ok(a, "POST", f"rooms/{quote(was_in)}/leave", {})
    for path, client in clients.items():
        # The state at her leave is looked up by its keys; the events are read of what is asked for.
        got = few("lazy members after the leave", lambda: client.sync(patterns(LAZY)), of="e.json")
        members = {key for kind, key in state(got) if kind == MEMBER}
        check(alice in members and len(members) < 5, f"her membership comes with those of who spoke ({sorted(members)})")


if __name__ == "__main__":
    run_lab(["peer"], run)
