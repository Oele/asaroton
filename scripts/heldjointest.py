#!/usr/bin/env python3
"""A join waits for other servers without holding up anybody else's (tracker #694).

The answer to a join can need more from other servers: the keys of the servers of its events, and
auth events that it does not have. Only so many joins are checked and stored at once. On a
throwaway server with mock servers:

  * while that many joins wait for a server that gives such events slowly, or for the keys of one
    that says nothing, a join to a room elsewhere goes on as if nothing were the matter;
  * a server that gives them slowly still gives them: everybody is in the room;
  * one that hangs up is not asked for the next one. Who came in by those events is in the room
    later, when it does answer.

Needs what scripts/fedlab.py needs. Runs on every storage (ASAROTON_LAB_BACKEND).

Usage: scripts/heldjointest.py
"""
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote, unquote

from fedlab import check, run_lab, wait_for
from slowjointest import DeadServer, Room, serve_joins

# As many joins as are checked at once (`MIDDLING_AT_ONCE` in whole_states.rs).
AT_ONCE = 8
GUESTS = 3
# How long the slow server takes for each event.
SLOW = 4
# A join that nothing holds up is done long before.
PROMPT = 5


def run(hs, peers):
    slow, mute, prompt, one = (peers[label] for label in ("slow", "mute", "prompt", "one"))
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    rooms, fetched, silent = {}, [], [True]

    def made(peer, name, servers=()):
        room = rooms[f"!{name}:{peer.name}"] = Room(peer, name, servers)
        return room

    def with_guests(room):
        """Members who came in by an invitation that the answer to a join lacks."""
        for n in range(GUESTS):
            guest = f"@guest{n}:{one.name}"
            invite = room.add("m.room.member", {"membership": "invite"}, [*room.auth, room.member], guest)
            room.lacking.add(invite)
            room.add("m.room.member", {"membership": "join"}, [*room.auth, invite], guest, server=one, sender=guest)
        return room

    def event(handler, match):
        event_id = unquote(match[1])
        fetched.append(event_id)
        [found] = [room.events[event_id] for room in rooms.values() if event_id in room.events]
        if found["room_id"].endswith(mute.name) and silent[0]:
            handler.close_connection = True
            return handler.connection.shutdown(socket.SHUT_RDWR)
        if found["room_id"].endswith(slow.name):
            time.sleep(SLOW)
        handler.answer(200, {"origin": slow.name, "origin_server_ts": 1, "pdus": [found]})

    def state(handler, match):
        room = rooms[unquote(match[1])]
        handler.answer(200, {"pdus": room.at_join, "auth_chain": room.chain()})

    joins = {}
    for peer in (slow, mute, prompt):
        joins[peer.label], _, _ = serve_joins(peer, rooms)
        peer.routes.append((re.compile(r"/_matrix/federation/v1/event/([^/?]+)"), event))
        peer.routes.append((re.compile(r"/_matrix/federation/v1/state/([^/?]+)\?"), state))
        peer.routes.append((re.compile(r"/_matrix/key/v2/query/"), lambda handler, _: handler.answer(200, {"server_keys": []})))

    def join(room, token):
        room.at_join = room.current()
        started = time.monotonic()
        status, answer = hs.req("POST", f"/_matrix/client/v3/join/{quote(room.id)}?server_name={quote(room.peer.name)}", {}, token)
        return status, answer, time.monotonic() - started

    def members(room, token):
        status, answer = hs.req("GET", f"/_matrix/client/v3/rooms/{quote(room.id)}/joined_members", None, token)
        assert status == 200, (status, answer)
        return set(answer["joined"])

    def meanwhile(waited_for, waits, name, there):
        """Alice's joins of these rooms, and how one of Bob's went when all of hers waited."""
        with ThreadPoolExecutor(AT_ONCE) as pool:
            hers = [pool.submit(join, room, a) for room in waited_for]
            assert wait_for(waits, 10, 0.05), name
            time.sleep(0.5)
            status, answer, seconds = join(made(prompt, name), b)
            check(status == 200 and seconds < PROMPT and not any(future.done() for future in hers),
                  f"Bob joins a room elsewhere while Alice's joins go on ({status} {answer}, {seconds:.1f} s)")
            done = [future.result(timeout=90) for future in hers]
        check({status for status, _, _ in done} == {200}, f"she gets into all her rooms ({done[0]})")
        check(all(members(room, a) == {alice, room.owner, *there} for room in waited_for), "with everyone who could be checked")

    print("-- through a server that is slow to give what its answer lacks")
    guests = {f"@guest{n}:{one.name}" for n in range(GUESTS)}
    hers = [with_guests(made(slow, f"slow{n}")) for n in range(AT_ONCE)]
    meanwhile(hers, lambda: all(room.lacking & set(fetched) for room in hers), "first", guests)
    check(sorted(fetched) == sorted(event_id for room in hers for event_id in room.lacking), f"each event was asked for once ({len(fetched)})")

    print("-- with a member whose server says nothing")
    dead = [DeadServer(3 * PROMPT) for _ in range(AT_ONCE)]
    hers = [made(slow, f"keys{n}", [server, one]) for n, server in enumerate(dead)]
    meanwhile(hers, lambda: all(server.asked for server in dead), "second", {f"@member:{one.name}"})

    print("-- through a server that hangs up")
    fetched.clear()
    room = with_guests(made(mute, "mute"))
    status, answer, seconds = join(room, a)
    asked = list(fetched)
    check(status == 200 and members(room, a) == {alice, room.owner}, f"Alice is in the room with those who could be checked ({status} {answer}, {seconds:.1f} s)")
    # The same one is asked for once more when the connection was one that was kept.
    check(len(set(asked)) == 1 and len(asked) <= 2, f"it was asked for one event, not for all that its answer lacks ({asked})")
    silent[0] = False
    check(wait_for(lambda: members(room, a) == {alice, room.owner, *guests}, 60), f"the others are there when it answers ({members(room, a)})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["slow", "mute", "prompt", "one"], run,
            'unchecked_event_retry_secs = 1\nallowed_internal_ranges = ["127.0.0.0/8"]')
