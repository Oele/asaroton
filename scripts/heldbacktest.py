#!/usr/bin/env python3
"""What a room holds back is looked at again without having all of it in memory (tracker #693).

A room can hold any number of events that were soft-failed and are still sticky, that were rejected,
or that were set aside for want of an auth event. When the state changes, or when an event that had
been set aside can be checked after all, they are gone through a part at a time. On a throwaway
server with a mock server whose events take far more memory than their text:

  * at a change of the room's state, 200 soft-failed sticky events;
  * once an event passes that was set aside, 200 that were rejected, and the ones among them that
    were rejected for citing it are accepted, wherever they stand.

Needs what scripts/fedlab.py needs, and /proc of Linux to see how much memory the server takes.
Takes about a minute. Runs on every storage (ASAROTON_LAB_BACKEND).

Usage: scripts/heldbacktest.py [--keep]
"""
import os
import re
import time
from urllib.parse import quote

from fedlab import RoomThere, check, query, run_lab, wait_for

EVENTS = 200
# Each number takes some 32 bytes as a value: a megabyte for an event of 60 KB.
HEAVY = {"msgtype": "m.text", "body": "heavy", "numbers": [0] * 29_000}
# The events of a part, some 16, and what else the server does meanwhile.
MOST_MB = 90


def run(hs, peers):
    mock = peers["mock"]
    _, a = hs.register("alice")

    def memory(field):
        with open(f"/proc/{hs.proc.pid}/status") as status:
            return int(re.search(rf"{field}:\s+(\d+) kB", status.read())[1]) // 1024

    def grows(what, done):
        """How many MB more than before the server takes at most, while `what` leads to `done`."""
        time.sleep(1)
        with open(f"/proc/{hs.proc.pid}/clear_refs", "w") as peak:
            peak.write("5")
        before = memory("VmRSS")
        what()
        check(wait_for(done, 60, 0.2), "it was gone through")
        time.sleep(1)
        return memory("VmHWM") - before

    def push(there, ids):
        for start in range(0, len(ids), 10):
            there.push(*ids[start:start + 10])

    def is_in(event_id):
        return query(f"SELECT event_id FROM events WHERE event_id = '{event_id}' AND NOT rejected AND NOT soft_failed AND NOT outlier") != []

    print("-- soft-failed sticky events")
    there, _, *users = RoomThere.made(mock, hs, a, "admin", *(f"user{n}" for n in range(4)))
    path = f"/_matrix/client/v3/rooms/{quote(there.room_id)}/state/m.room.power_levels/"
    levels = hs.req("GET", path, None, a)[1]

    def set_level_of_light(level):
        st, r = hs.req("PUT", path, {**levels, "events": {**levels.get("events", {}), "m.room.message": 50, "light": level}}, a)
        assert st == 200, (st, r)

    set_level_of_light(50)
    sticky = {"sticky": {"duration_ms": 600_000}}
    before = there.last
    heavy = [there.write(user, "m.room.message", HEAVY, [before], **sticky) for user in users for _ in range(EVENTS // 4 - 1)]
    light = there.write(users[0], "light", {}, [before], **sticky)
    push(there, heavy + [light])
    check(not is_in(light), "they are soft-failed")
    grown = grows(lambda: set_level_of_light(0), lambda: is_in(light))
    check(grown < MOST_MB, f"at a change of the state the server grows by {grown} MB")

    print("-- rejected events")
    there, _, bob = RoomThere.made(mock, hs, a, "admin", "bob")
    before = there.last
    refuse = lambda handler: handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})
    kept_back = there.write(bob, "m.room.member", {"membership": "join", "displayname": "first"}, [before], state_key=bob)
    there.instead.update({("event", kept_back): refuse, "event_auth": refuse})
    aside = there.write(bob, "m.room.member", {"membership": "join", "displayname": "second"}, [before], auth=there.after[kept_back], state_key=bob)
    cite = lambda: there.say(bob, "cites what was set aside", [before], auth=there.after[aside])
    # Bob may not name the room.
    names = [there.write(bob, "m.room.name", {"name": "heavy", **HEAVY}, [before], state_key="") for _ in range(EVENTS)]
    messages = [cite(), cite()]
    push(there, [aside, messages[0], *names, messages[1]])
    check(not any(map(is_in, [aside, *messages])), "what cites an event that cannot be had is not taken in")
    grown = grows(there.instead.clear, lambda: all(map(is_in, [aside, *messages])))
    check(grown < MOST_MB, f"once that event is there, the server grows by {grown} MB")


if __name__ == "__main__":
    # Otherwise each thread that read a part keeps the memory that it freed.
    os.environ["MALLOC_ARENA_MAX"] = "1"
    run_lab(["mock"], run, "unchecked_event_retry_secs = 2")
