#!/usr/bin/env python3
"""The states and auth chains that are fetched for received events share an amount of memory.

They are in memory until they are stored, which can take a while when the other server is slow. On a
throwaway server, which has less of that memory than a real one, with mock servers:

  * while a slow server gives a large state, an event of another server whose state does not fit
    beside it waits, and so does one whose auth chain does not fit;
  * the slow one holds no more than what it gave: events that need little, or what is left, are taken
    in meanwhile;
  * those that wait are taken in later, with the whole state, without being sent again;
  * a server that only says how large the state is takes nothing from the others.

Needs what scripts/fedlab.py needs. Takes about half a minute. Runs on every storage
(ASAROTON_LAB_BACKEND).

Usage: scripts/fetchmemorytest.py [--keep]
"""
import threading
from concurrent.futures import ThreadPoolExecutor

from fedlab import RoomThere, check, query, run_lab, wait_for

# An event with these takes some 30 kB of text, and counts for close to 1 MiB of memory.
VALUES = [0] * 15_000
# So many of them take two thirds of what a debug build has (`TOGETHER` in answers.rs).
MANY = 24
AFTER_GAP = ["just after the gap", "pushed"]


def run(hs, peers):
    _, a = hs.register("alice")
    go_on = threading.Event()

    def with_large_state(peer, many):
        there, bob = RoomThere.made(peer, hs, a, "bob")
        events = [there.write(bob, "org.example.large", {"values": VALUES}, state_key=str(n)) for n in range(many)]
        return there, bob, events

    def stored(event_id):
        return [bool(int(row[0])) for row in query(f"SELECT CASE WHEN rejected THEN 1 ELSE 0 END FROM events WHERE event_id = '{event_id}'")]

    def waits(event_id):
        return query(f"SELECT event_id FROM events_awaiting_auth WHERE event_id = '{event_id}'") != []

    first, bob, events = with_large_state(peers["slow"], MANY)
    other, dan, _ = with_large_state(peers["other"], MANY)
    small, eve, _ = with_large_state(peers["other"], 3)
    middle, fay, _ = with_large_state(peers["other"], MANY // 3)
    chain, gus = RoomThere.made(peers["other"], hs, a, "gus")
    start = chain.last
    for _ in range(MANY):
        chain.write(gus, "m.room.member", {"membership": "join", "values": VALUES}, state_key=gus)
    speaks = chain.say(gus, "after many changes", [start], auth=chain.after[chain.last])

    def hold(there, event_id):
        def held(handler):
            go_on.wait(25)
            handler.answer(200, {"origin": there.peer.name, "origin_server_ts": 0, "pdus": [there.events[event_id]]})
        there.instead[("event", event_id)] = held

    hold(first, events[0])
    with ThreadPoolExecutor(1) as pool:
        print("-- while a large state is fetched")
        theirs = pool.submit(first.after_gap, bob)
        try:
            assert wait_for(lambda: first.count("event") >= MANY, 20, 0.05), first.count("event")
            took = other.after_gap(dan)
            check("error" in took, f"an event that needs another one is not taken now ({took})")
            check(stored(other.pushed) == [] and waits(other.pushed), "nor is it rejected: it waits")
            took = chain.push(speaks)
            check(chain.said() == [] and waits(speaks), f"one with a large auth chain waits too ({took})")
            for there, user, what in ((small, eve, "little"), (middle, fay, "what is left")):
                took = there.after_gap(user)
                check(took == {} and there.said() == AFTER_GAP, f"one that needs {what} is there at once ({took})")
            check(not theirs.done(), "all of that while the first is under way")
        finally:
            go_on.set()
        took = theirs.result(timeout=60)
        check(took == {} and first.here() == first.after[first.last], f"the first is taken in, with its state ({took})")

    print("-- after that")
    check(wait_for(lambda: other.said() == AFTER_GAP, 60, 0.5), "the event that had to wait is there")
    check(other.here() == other.after[other.last], "with the whole state")
    check(wait_for(lambda: chain.said() == ["after many changes"], 60, 0.5), "and so is the one with the auth chain")
    check(stored(speaks) == [False] and not waits(speaks) and not waits(other.pushed), "neither waits any more")

    print("-- while a large state is announced")
    go_on.clear()
    first, bob, events = with_large_state(peers["slow"], MANY)
    other, dan, _ = with_large_state(peers["other"], MANY)
    # Its last one is the event at the gap, which is asked for before the state.
    for event_id in events[:-1]:
        hold(first, event_id)
    with ThreadPoolExecutor(1) as pool:
        theirs = pool.submit(first.after_gap, bob)
        try:
            assert wait_for(lambda: first.count("event") > 1, 20, 0.05), first.count("event")
            took = other.after_gap(dan)
            check(took == {} and other.here() == other.after[other.last], f"another large one is fetched ({took})")
            check(not theirs.done(), "all of that while the first is under way")
        finally:
            go_on.set()
        took = theirs.result(timeout=60)
        check(took == {} and first.here() == first.after[first.last], f"the first is taken in when it comes ({took})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["slow", "other"], run, "unchecked_event_retry_secs = 4")
