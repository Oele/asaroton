#!/usr/bin/env python3
"""An event whose server does not give its keys just then is checked later (tracker #696).

A server in the room passes on what a user of a third server did, and that third one does not answer
for its keys. That says nothing about the event. On a throwaway server with mock servers, one of
which is also the notary:

  * the join of such a user is there once their server answers, and so is a message that builds on
    it, without anything new in the room: when the notary says that it has no keys of that server
    as well as when it does not answer either, and when the join itself never came by /send;
  * no more than twenty events of a server in a room wait, whatever servers they name: the newest.
    What waits for another server stays, and the servers that they name are not asked for each;
  * a server that is not in the room has nothing wait;
  * an event with a wrong signature, or signed with a key that its server does not know, is refused
    at once, and so is one that builds on it.

Needs what scripts/fedlab.py needs. Takes about a minute, for the pauses. Runs on every storage
(ASAROTON_LAB_BACKEND).

Usage: scripts/latekeystest.py [--keep]
"""
import re
import time
from types import SimpleNamespace

from nacl.signing import SigningKey

from fedlab import RoomThere, b64, check, query, run_lab, wait_for
from slowjointest import DeadServer

RETRY_SECS = 2
SILENT = 503, {"errcode": "M_UNKNOWN", "error": "mock"}


def run(hs, peers):
    resident, other, outsider = peers["resident"], peers["other"], peers["outsider"]
    _, a = hs.register("alice")
    notary = [(200, {"server_keys": []})]
    resident.routes.append((re.compile(r"/_matrix/key/v2/query/"), lambda handler, _match: handler.answer(*notary[0])))

    def waiting(there, origin=None):
        rows = query(f"SELECT event_id, origin FROM events_awaiting_auth WHERE room_id = '{there.room_id}'")
        return {event_id for event_id, by in rows if origin in (None, by)}

    def late_join(late, how, pushed=True):
        """Carol joins while her server is silent, and the admin says something to her."""
        there, admin = RoomThere.made(resident, hs, a, "admin")
        carol = f"@carol:{late.name}"
        late.keys_answer = SILENT
        join = there.member(carol, "join", by=late)
        if pushed:
            there.push(join)
        hello = there.say(admin, "hello Carol")
        there.push(hello)
        check(carol not in there.joined() and there.said() == [], f"{how}: nobody can tell yet whether Carol is there")
        listed = waiting(there)
        check(listed == ({join, hello} if pushed else {hello}), f"what was sent waits ({len(listed)})")
        late.keys_answer = None
        came = wait_for(lambda: carol in there.joined() and there.said() == ["hello Carol"], 40, 0.3)
        check(came, f"her server answers: she is there, with what was said to her ({carol in there.joined()}, {there.said()})")
        check(wait_for(lambda: not waiting(there), 40, 0.3), "nothing waits any more")

    print("-- the join of a user whose server is silent")
    late_join(peers["one"], "the notary has no keys of her server")
    late_join(peers["two"], "her join did not come by itself", pushed=False)
    notary[0] = SILENT
    late_join(peers["three"], "the notary does not answer either")
    notary[0] = 200, {"server_keys": []}

    print("-- more than there is room for")
    there, admin = RoomThere.made(resident, hs, a, "admin")
    dora = other.join(hs.fed, there.room_id, "dora")
    there.look()
    before, late = there.last, peers["four"]
    late.keys_answer = SILENT
    of_other = there.member(f"@erin:{late.name}", "join", prevs=[before], by=late)
    given = {"origin": other.name, "origin_server_ts": 1, "pdus": [there.events[of_other]]}
    other.routes.append((re.compile(r"/_matrix/federation/v1/event/"), lambda handler, _match: handler.answer(200, given)))
    there.peer = other
    there.push(of_other)
    there.peer = resident
    gone = DeadServer()
    made_up = [there.member(f"@user{n}:{gone.name}", "join", prevs=[before], by=gone) for n in range(30)]
    # Nothing listens there.
    for n in range(10):
        nowhere = SimpleNamespace(name=f"127.0.0.1:{n + 1}", key=SigningKey.generate())
        made_up.append(there.member(f"@user:{nowhere.name}", "join", prevs=[before], by=nowhere))
    began = time.monotonic()
    for start in range(0, len(made_up), 20):
        there.push(*made_up[start:start + 20])
    listed = waiting(there, resident.name)
    check(listed == set(made_up[-20:]), f"of {len(made_up)} events that nobody can check, the newest 20 wait ({len(listed)})")
    check(waiting(there, other.name) == {of_other}, "and the one of another server still does")
    there.instead["missing"] = lambda handler: handler.answer(*SILENT)
    there.say(admin, "one", [before])
    two = there.say(admin, "two")
    there.push(two)
    listed = waiting(there, resident.name)
    check(two in listed and len(listed) == 20, f"there is room for one that came after them ({len(listed)})")
    there.instead.clear()
    came = wait_for(lambda: there.said() == ["one", "two"], 40, 0.3)
    check(came, f"which is taken in soon ({there.said()})")
    time.sleep(12)
    # Once more after each pause, of five seconds at least.
    most = 2 + (time.monotonic() - began) / 5
    check(1 <= gone.asked <= most, f"the server that they name was asked {gone.asked} times")
    late.keys_answer = None
    check(wait_for(lambda: f"@erin:{late.name}" in there.joined(), 60, 0.3), "who waited there is let in once their server answers")

    print("-- a server that is not in the room")
    there, admin = RoomThere.made(resident, hs, a, "admin")
    there.peer = outsider
    said = there.push(there.member(f"@fay:{gone.name}", "join", by=gone))
    check(said and waiting(there) == set(), f"what it passes on does not wait ({said})")

    print("-- a wrong signature")
    there, admin = RoomThere.made(resident, hs, a, "admin")
    grace = other.join(hs.fed, there.room_id, "grace")
    there.look()
    start = there.last
    forged = there.say(grace, "forged", by=other)
    there.events[forged]["signatures"][other.name]["ed25519:k1"] = b64(SigningKey.generate().sign(b"something else").signature)
    on_top = there.say(admin, "on top of what is forged")
    unknown = there.say(grace, "with another key", [start], by=other)
    signatures = there.events[unknown]["signatures"][other.name]
    signatures["ed25519:k0"] = signatures.pop("ed25519:k1")
    said = there.push(forged, on_top, unknown)
    check(all(said) and waiting(there) == set(), f"is refused at once, and does not wait, nor does what builds on it ({len(waiting(there))} wait)")
    check(there.said() == [], f"nothing of it is there ({there.said()})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["resident", "other", "outsider", "one", "two", "three", "four"], run,
            f'unchecked_event_retry_secs = {RETRY_SECS}\nallowed_internal_ranges = ["127.0.0.0/8"]')
