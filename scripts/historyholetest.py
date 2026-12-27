#!/usr/bin/env python3
"""Paging back goes on past an event that cannot be taken in.

Another server gives a page of history, and one event in it is of no use here. On a throwaway
server with mock servers, a client reads all that is good on both sides of:

  * a message of a server that is gone, whose key nobody has: as the first event that is missing,
    in the middle of a page, as the last of one, and as many in a row as fill several pages;
  * a message with a number that canonical JSON does not have, in a room of an old version;
  * a message that names an auth event which nobody has;
  * a message that was not allowed;
  * a join that cannot be verified, with what its user said.

An answer that has nothing to do with what was asked for is still not taken.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/historyholetest.py
"""
import time

from fedlab import RoomThere, check, run_lab, signed_event

RETRY_SECS = 1


def run(hs, peers):
    far, gone = peers["far"], peers["gone"]
    alice, a = hs.register("alice")
    gus = f"@gus:{gone.name}"
    # A server whose keys nobody has.
    gone.httpd.shutdown()
    gone.httpd.server_close()

    def reads(what, bad, most, after=3, *, version="11", waits=False):
        there, bob, mal = RoomThere.made(far, hs, a, "bob", "mal", room_version=version)
        for n in range(3):
            there.say(bob, f"old {n}")
        bad(there, bob, mal)
        for n in range(after):
            there.say(bob, f"new {n}")
        took = there.after_gap(bob)
        if waits:
            check(bool(took.get("error")), f"{what}: the room waits for it at first ({took})")
            time.sleep(5 * RETRY_SECS + 1)
            took = there.push(there.last)
        there.most = most
        said = there.said()
        expected = [f"old {n}" for n in range(3)] + [f"new {n}" for n in range(after)] + ["just after the gap", "pushed"]
        check(took == {} and said == expected, f"{what}, {most} events a page: all that is good is read ({took}, {said})")
        check(there.count("backfill") <= 25, f"{what}: with a few requests ({there.count('backfill')})")
        return there

    def of_gone(number):
        def bad(there, _bob, _mal):
            for n in range(number):
                there.say(gus, f"gus {n}", by=gone)
        return bad

    print("-- a message of a server that is gone")
    reads("the first that is missing", of_gone(1), 100, after=0)
    reads("the first that is missing", of_gone(1), 1, after=0)
    reads("in the middle", of_gone(1), 100)
    reads("last of a page", of_gone(1), 4)
    reads("thirty in a row", of_gone(30), 10)

    print("-- other events that are of no use")

    def fraction(there, bob, _mal):
        there.write(bob, "m.room.message", {"msgtype": "m.text", "body": "a fraction", "n": 1.5})

    def unchecked(there, bob, _mal):
        nobody_has, _ = signed_event(far.name, far.key, "ed25519:k1", {"type": "x", "room_id": there.room_id, "sender": bob, "content": {}, "prev_events": [], "auth_events": [], "depth": 1, "origin_server_ts": 1})
        there.say(bob, "unchecked", auth={**there.after[there.last], ("m.room.member", bob): nobody_has})

    def refused(there, _bob, _mal):
        there.say(f"@nobody:{far.name}", "not allowed")

    for what, bad, version in (("a number with a fraction", fraction, "5"), ("an auth event that nobody has", unchecked, "11"), ("a message that was not allowed", refused, "11")):
        for most in (100, 4, 1):
            reads(what, bad, most, version=version)
        reads(f"{what}, the first that is missing", bad, 100, after=0, version=version)

    def came_in(there, _bob, _mal):
        there.member(gus, "join", by=gone)
        there.say(gus, "gus", by=gone)

    for most in (100, 2):
        reads("a join of a server that is gone", came_in, most, waits=True)

    print("-- an answer that does not reach back")
    there, bob = RoomThere.made(far, hs, a, "bob")
    start = there.last
    there.say(bob, "in the gap")
    there.after_gap(bob)
    aside = there.say(bob, "something else", [start])
    there.instead["backfill"] = lambda handler: handler.answer(200, {"origin": far.name, "origin_server_ts": 1, "pdus": [there.events[aside]]})
    check(there.said() == ["just after the gap", "pushed"], "it is not taken for the history that was asked for")
    there.instead.clear()
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far", "gone"], run, f"unchecked_event_retry_secs = {RETRY_SECS}")
