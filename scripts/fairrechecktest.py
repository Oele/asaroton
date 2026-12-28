#!/usr/bin/env python3
"""Events that wait do not wait for one server (tracker #697).

One worker goes through the events that are to be looked at again. On a throwaway server with mock
servers:

  * a server that does not answer is waited for once in a round, not for each of its events in each of
    its rooms, and the event of another server that came after all of those is there soon;
  * its own events are there as well once it answers;
  * of a server that sends event after event which it cannot show to be allowed, the first 300 in a
    room are looked at again.

Needs what scripts/fedlab.py needs. Takes about two minutes. Runs on every storage
(ASAROTON_LAB_BACKEND).

Usage: scripts/fairrechecktest.py [--keep]
"""
import time

from fedlab import RoomThere, check, query, run_lab, wait_for

RETRY_SECS = 4
# How long the server that does not answer keeps a request.
SILENCE = 12
ROOMS = 4


def run(hs, peers):
    _, a = hs.register("alice")
    refuse = lambda handler: handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})
    busy = lambda handler: handler.answer(503, {"errcode": "M_UNKNOWN", "error": "mock"})
    asked = []

    def silent(handler):
        asked.append(time.monotonic())
        time.sleep(SILENCE)
        handler.close_connection = True

    def waiting(there):
        return {row[0] for row in query(f"SELECT event_id FROM events_awaiting_auth WHERE room_id = '{there.room_id}'")}

    print("-- a server that does not answer")
    rooms = []
    for peer in (*[peers["silent"]] * ROOMS, peers["other"]):
        there, admin = RoomThere.made(peer, hs, a, "admin")
        there.say(admin, "before")
        there.instead["missing"] = busy
        rooms.append((there, there.say(admin, "after")))
    for there, last in rooms:
        there.push(last)
    began = time.monotonic()
    check(all(waiting(there) == {last} for there, last in rooms), "an event waits in each room")
    *others, (there, _) = rooms
    there.instead.clear()
    # It gives the event, and is silent about what that builds on.
    for room, _ in others:
        room.instead["missing"] = silent
    came = wait_for(lambda: there.said() == ["before", "after"], (ROOMS + 1) * SILENCE + 20, 0.2)
    took = time.monotonic() - began
    check(came and took < RETRY_SECS + 2 * SILENCE, f"that of the server that answers is there after {took:.0f} s")
    time.sleep(max(0, began + RETRY_SECS + 1.5 * SILENCE - time.monotonic()))
    check(len(asked) == 1, f"the other one was waited for once in that time ({len(asked)})")
    for room, _ in others:
        room.instead.clear()
    came = wait_for(lambda: all(room.said() == ["before", "after"] for room, _ in others), 90, 0.5)
    check(came, "once it answers, its events are there too")

    print("-- a server with many events")
    there, _, bob = RoomThere.made(peers["other"], hs, a, "admin", "bob")
    start = there.last
    name = lambda name, **more: there.write(bob, "m.room.member", {"membership": "join", "displayname": name}, [start], state_key=bob, **more)
    withheld = name("kept back")
    there.instead.update({("event", withheld): refuse, "event_auth": refuse})
    events = [there.say(bob, f"number {n}", [start], auth=there.after[withheld]) for n in range(320)]
    for first in range(0, len(events), 40):
        there.push(*events[first:first + 40])
    check(waiting(there) == set(events[:300]), f"of {len(events)} events the first 300 are looked at again ({len(waiting(there))})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["silent", "other"], run, f"unchecked_event_retry_secs = {RETRY_SECS}")
