#!/usr/bin/env python3
"""Joining a large old room, many of whose servers no longer exist (tracker #447).

The members of an old room are on many servers that are gone. A server that joins needs the keys
of all of them to check the room's state. Each one used to be asked again for every event of its
users, one after the other, each time until the time limit; and a client that gave up and tried
again was told "a join to this room is already in progress". On a throwaway server, with a mock
server in whose room are the members of twelve servers that take a connection and say nothing:

  * the join takes about as long as one such server, not as long as all of them together, and
    each is asked once;
  * the members whose servers do answer are in the room, and the others are left out;
  * the same goes when what was left out is what other members came in by: it is not asked for
    again (tracker #594);
  * events of one such server that come later have it asked once, not for each of them, also when
    the notary has nothing about it (tracker #594);
  * a second join by the same user and one by another user, both during the first, wait for it and
    succeed, without a second join at the other server;
  * when the first one fails, the one that waited for it makes an attempt of its own;
  * a join and a knock through several servers go to the next one when the first does not answer.
    One that answers and then does not let the user in is no end either. When nobody lets the
    user in, the client hears what a server said, not that another one was silent;
  * the summary of a room (what a client shows before joining) comes from the second server when
    the first does not answer.

Needs what scripts/fedlab.py needs. Runs on every storage (ASAROTON_LAB_BACKEND).

Usage: scripts/slowjointest.py
"""
import re
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote, unquote

from nacl.signing import SigningKey

from fedlab import check, run_lab, signed_event, wait_for

DEAD_SERVERS = 12
# How long a server that is gone keeps a connection open before it closes it.
SILENCE = 1.0


class DeadServer:
    """Takes connections, says nothing, and hangs up after a while."""

    def __init__(self, silence=None):
        # Looked up here, as another lab sets it.
        self.silence = silence or SILENCE
        self.listener = socket.create_server(("127.0.0.1", 0), backlog=64)
        self.name = f"127.0.0.1:{self.listener.getsockname()[1]}"
        self.key = SigningKey.generate()
        self.asked = 0
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            connection, _ = self.listener.accept()
            self.asked += 1
            threading.Timer(self.silence, connection.close).start()


class Room:
    """A room at `peer` with its owner and a member on each of `servers`."""

    def __init__(self, peer, name, servers=()):
        self.peer, self.id = peer, f"!{name}:{peer.name}"
        self.owner = f"@owner:{peer.name}"
        # What the answer to a join leaves out of the auth chain.
        self.state, self.events, self.lacking = [], {}, set()
        self.now = int(time.time() * 1000) - 60_000
        create = self.add("m.room.create", {"room_version": "11"}, [])
        self.member = self.add("m.room.member", {"membership": "join"}, [create], self.owner)
        power = self.add("m.room.power_levels", {"users": {self.owner: 100}}, [create, self.member])
        rules = self.add("m.room.join_rules", {"join_rule": "public"}, [create, self.member, power])
        self.auth = [create, power, rules]
        self.last = rules
        for server in servers:
            user = f"@member:{server.name}"
            self.add("m.room.member", {"membership": "join"}, self.auth, user, server=server, sender=user)

    def add(self, kind, content, auth, key="", server=None, sender=None):
        server = server or self.peer
        event_id, event = signed_event(server.name, server.key, "ed25519:k1", {
            "type": kind, "room_id": self.id, "sender": sender or self.owner, "content": content, "state_key": key,
            "auth_events": auth, "prev_events": [self.last] if self.state else [], "depth": len(self.state) + 1,
            "origin_server_ts": self.now + len(self.state)})
        self.state.append(event)
        self.events[event_id] = event
        self.last = event_id
        return event_id

    def member_event(self, user):
        return next(event_id for event_id, event in reversed(self.events.items()) if event["state_key"] == user)

    def auth_of(self, user):
        """The auth events of what a member sends now."""
        return [*self.auth[:2], self.member_event(user)]

    def chain(self):
        return [event for event_id, event in self.events.items() if event_id not in self.lacking]

    def current(self):
        return list({(event["type"], event["state_key"]): event for event in self.state}.values())


def serve_joins(peer, rooms):
    """Answer joins to these rooms. Returns the joins asked for, the gate each answer waits for,
    and the set of rooms whose joins fail."""
    joins, gate, broken = [], threading.Event(), set()
    gate.set()

    def make_join(handler, match):
        room, user = rooms[unquote(match[1])], unquote(match[2])
        handler.answer(200, {"room_version": "11", "event": {
            "type": "m.room.member", "room_id": room.id, "sender": user, "state_key": user,
            "content": {"membership": "join"}, "auth_events": room.auth, "prev_events": [room.last],
            "depth": len(room.state) + 1, "origin_server_ts": int(time.time() * 1000)}})

    def send_join(handler, match, body):
        room = rooms[unquote(match[1])]
        joins.append((room.id, body["sender"]))
        failing = room.id in broken
        gate.wait(20)
        # A response without the create event does not pass the check.
        handler.answer(200, {"origin": peer.name, "event": body, "members_omitted": False,
                             "state": [] if failing else room.current(), "auth_chain": [] if failing else room.chain()})
    peer.routes.append((re.compile(r"/_matrix/federation/v1/make_join/([^/]+)/([^/?]+)"), make_join))
    peer.put_routes.append((re.compile(r"/_matrix/federation/v2/send_join/([^/]+)/"), send_join))
    return joins, gate, broken


def run(hs, peers):
    resident, living = peers["resident"], [peers["one"], peers["two"]]
    dead = [DeadServer() for _ in range(DEAD_SERVERS)]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    large, small, fickle, around, onward, shut = rooms = (
        Room(resident, "large", [*dead, *living]), *(Room(resident, name) for name in ("small", "fickle", "around", "onward", "shut")))
    gone = [DeadServer() for _ in range(DEAD_SERVERS)]
    invited = Room(resident, "invited", gone)
    for n, server in enumerate(gone):
        guest, host = f"@guest{n}:{living[0].name}", f"@member:{server.name}"
        came_in = next(event_id for event_id, event in invited.events.items() if event["state_key"] == host)
        invite = invited.add("m.room.member", {"membership": "invite"}, [*invited.auth, came_in], guest, server=server, sender=host)
        invited.add("m.room.member", {"membership": "join"}, [*invited.auth, invite], guest, server=living[0], sender=guest)
    joins, gate, broken = serve_joins(resident, {room.id: room for room in (*rooms, invited)})
    fetched, notary_asked = [], []

    def event(handler, match):
        fetched.append(unquote(match[1]))
        found = [event for room in (*rooms, invited) for event_id, event in room.events.items() if event_id == fetched[-1]]
        handler.answer(200 if found else 404, {"origin": resident.name, "origin_server_ts": 1, "pdus": found})

    def as_notary(handler, _match):
        notary_asked.append(1)
        handler.answer(200, {"server_keys": []})
    resident.routes.append((re.compile(r"/_matrix/federation/v1/event/([^/?]+)"), event))
    resident.routes.append((re.compile(r"/_matrix/key/v2/query/"), as_notary))

    def join(room, token, via=(resident,), verb="join"):
        started = time.monotonic()
        servers = "&".join(f"server_name={quote(server.name)}" for server in via)
        status, answer = hs.req("POST", f"/_matrix/client/v3/{verb}/{quote(room.id)}?{servers}", {}, token)
        return status, answer, time.monotonic() - started

    def members(room, token):
        status, answer = hs.req("GET", f"/_matrix/client/v3/rooms/{quote(room.id)}/joined_members", None, token)
        assert status == 200, (status, answer)
        return set(answer["joined"])

    print("-- a room with many servers that are gone")
    status, answer, seconds = join(large, a)
    check(status == 200, f"Alice joins ({status} {answer})")
    check(seconds < 8 * SILENCE, f"in {seconds:.1f} s; {DEAD_SERVERS} silent servers of {SILENCE:.0f} s each in a row would be {DEAD_SERVERS * SILENCE:.0f} s")
    asked = [server.asked for server in dead]
    check(set(asked) == {1}, f"each of them was asked for its key once ({sorted(set(asked))} connections)")
    expected = {alice, large.owner, *(f"@member:{server.name}" for server in living)}
    found = members(large, a)
    check(found == expected, f"the owner, Alice and the members of the servers that answer are in the room ({len(found)} of {len(expected)})")

    status, answer, seconds = join(invited, a)
    check(status == 200 and seconds < 8 * SILENCE, f"she joins one where such members invited others ({status} {answer}, {seconds:.1f} s)")
    asked = [server.asked for server in gone]
    check(set(asked) == {1}, f"each of their servers was asked for its key once ({sorted(set(asked))} connections)")
    check(fetched == [], f"and what was left out is not asked for again ({len(fetched)} events)")

    def during_the_first(room, *tokens):
        """The answers to joins by the holders of `tokens`, all sent while the first is held."""
        gate.clear()
        with ThreadPoolExecutor(max_workers=len(tokens)) as pool:
            try:
                before = len(joins)
                first = pool.submit(join, room, tokens[0])
                assert wait_for(lambda: len(joins) > before, 10)
                others = [pool.submit(join, room, token) for token in tokens[1:]]
                time.sleep(1.5)
                waiting = not any(other.done() for other in others)
            finally:
                broken.discard(room.id)
                gate.set()
            return waiting, [future.result(timeout=30)[:2] for future in (first, *others)]

    print("-- joins during a join")
    waited, answers = during_the_first(small, a, a, b)
    check(waited, "a second join by Alice and one by Bob wait while the first is going on")
    check(all(status == 200 for status, _ in answers), f"all three succeed ({answers})")
    check([user for room, user in joins if room == small.id] == [alice], "the other server got one join, Alice's")
    check(members(small, b) == {alice, bob, small.owner}, "Alice and Bob are both in the room")

    broken.add(fickle.id)
    waited, answers = during_the_first(fickle, a, b)
    check(waited and answers[0][0] >= 500, f"the first join fails ({answers[0]})")
    check(answers[1][0] == 200, f"and the one that waited succeeds by itself ({answers[1]})")
    check([user for room, user in joins if room == fickle.id] == [alice, bob], "the other server got a join from each")

    print("-- events of a server that is gone")
    late = DeadServer()
    notary_asked.clear()

    def transaction(names):
        pdus = [signed_event(late.name, late.key, "ed25519:k1", {
            "type": "m.room.member", "room_id": small.id, "sender": f"@{name}:{late.name}", "state_key": f"@{name}:{late.name}",
            "content": {"membership": "join"}, "auth_events": small.auth, "prev_events": [small.last], "depth": 9,
            "origin_server_ts": int(time.time() * 1000)})[1] for name in names]
        started = time.monotonic()
        status, _ = resident.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}",
                                 {"origin": resident.name, "origin_server_ts": int(time.time() * 1000), "pdus": pdus, "edus": []})
        return status, time.monotonic() - started
    with ThreadPoolExecutor(2) as pool:
        sent = list(pool.map(transaction, (["a", "b", "c", "d"], ["e", "f", "g", "h"])))
    slowest = max(seconds for _, seconds in sent)
    check([status for status, _ in sent] == [200, 200] and late.asked == 1 and len(notary_asked) == 1,
          f"eight of them, in two transactions: it is asked once, and so is the notary ({late.asked}, {len(notary_asked)})")
    check(slowest < 3 * SILENCE, f"and nobody waits for it eight times ({slowest:.1f} s)")

    print("-- through a server that does not answer, and another")
    silence = 12

    def silent(handler, _match):
        time.sleep(silence)
        handler.answer(500, {})

    def forbidden(handler, _match):
        handler.answer(403, {"errcode": "M_FORBIDDEN", "error": "not you"})
    living[0].routes.append((re.compile(r"/_matrix/federation/v1/make_(join|knock)/"), silent))
    status, answer, seconds = join(around, a, (living[0], resident))
    check(status == 200 and seconds < 8, f"a join succeeds while the first server is still silent ({status} {answer}, {seconds:.1f} s)")

    others, _, failing = serve_joins(living[1], {onward.id: onward})
    failing.add(onward.id)
    status, answer, seconds = join(onward, a, (living[0], living[1], resident))
    check(status == 200 and others == [(onward.id, alice)] and seconds < 8,
          f"also when the second one takes the join and gives no good answer ({status} {answer}, {len(others)} joins there, {seconds:.1f} s)")

    def make_knock(handler, match):
        handler.answer(200, {"room_version": "11", "event": {
            "type": "m.room.member", "room_id": shut.id, "sender": bob, "state_key": bob, "content": {"membership": "knock"},
            "auth_events": shut.auth, "prev_events": [shut.last], "depth": 9, "origin_server_ts": int(time.time() * 1000)}})
    knocks = []

    def send_knock(handler, _match, body):
        knocks.append(body["sender"])
        handler.answer(200, {"knock_room_state": []})
    resident.routes.append((re.compile(r"/_matrix/federation/v1/make_knock/"), make_knock))
    resident.put_routes.append((re.compile(r"/_matrix/federation/v1/send_knock/"), send_knock))
    status, answer, seconds = join(shut, b, (living[0], resident), "knock")
    check(status == 200 and knocks == [bob] and seconds < 8, f"and so does a knock ({status} {answer}, {seconds:.1f} s)")

    # From here on nobody joins through the resident any more.
    resident.routes.insert(0, (re.compile(r"/_matrix/federation/v1/make_join/"), forbidden))
    silence = 4
    for via in ((living[0], resident), (resident, living[0])):
        status, answer, seconds = join(shut, a, via)
        check((status, answer.get("errcode")) == (403, "M_FORBIDDEN"), f"a refusal by one and silence of the other is a refusal ({status} {answer}, {seconds:.1f} s)")
    silence = 12

    print("-- the summary of a room")

    def hierarchy(handler, _match):
        handler.answer(200, {"room": {"room_id": "!shown:" + resident.name, "name": "Shown", "num_joined_members": 3, "guest_can_join": False,
                                      "world_readable": True, "join_rule": "public", "children_state": []}, "children": [], "inaccessible_children": []})

    pattern = re.compile(r"/_matrix/federation/v1/hierarchy/")
    resident.routes.append((pattern, hierarchy))
    living[0].routes.append((pattern, silent))
    started = time.monotonic()
    status, answer = hs.req("GET", f"/_matrix/client/v1/room_summary/{quote('!shown:' + resident.name)}?via={quote(living[0].name)}&via={quote(resident.name)}", None, a)
    seconds = time.monotonic() - started
    check(status == 200 and answer.get("name") == "Shown", f"the second server's summary is shown ({status} {answer.get('name')})")
    check(seconds < 8, f"after {seconds:.1f} s, while the first server was still silent")


if __name__ == "__main__":
    run_lab(["resident", "one", "two"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
