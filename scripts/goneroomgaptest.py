#!/usr/bin/env python3
"""A room that an administrator deletes while this server asks another one about it stays gone
(tracker #610).

What comes before an event is asked for without the room being locked. On a throwaway server with a
mock server that answers only when the room has been deleted: nothing of the answer is stored, for an
event that comes in and for one that had to wait and is asked for again. Another room goes on.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/goneroomgaptest.py
"""
import threading, time, urllib.parse

from fedlab import RoomThere, check, query, run_lab, wait_for
from roomadminfedtest import admin, ok

RETRY_SECS = 1
TABLES = ("events", "state_groups", "room_memberships", "current_state_events", "missing_events", "forward_extremities", "events_awaiting_auth")


def left_of(room):
    """How many rows there are of a room, by table."""
    counts = {table: int(query(f"SELECT count(*) FROM {table} WHERE room_id = '{room}'")[0][0]) for table in TABLES}
    return {table: n for table, n in counts.items() if n}


def busy(handler):
    handler.answer(503, {"errcode": "M_UNKNOWN", "error": "mock"})


def run(hs, peers):
    far = peers["far"]
    _, a = hs.register("alice")
    _, operator = admin(hs)
    other, carl = RoomThere.made(far, hs, a, "carl")

    for how, kind, again in (("what is missing", "missing", False), ("the state", "state_ids", False), ("a part of it", "event", False), ("what had to wait", "event", True)):
        there, bob, mal = RoomThere.made(far, hs, a, "bob", "mal")
        ban = there.member(bob, "ban", mal)
        there.member(f"@new:{far.name}", "join")
        there.say(bob, "in the gap")
        key = ("event", ban) if kind == "event" else kind
        asked, gone = threading.Event(), threading.Event()

        def late(handler):
            what = there.asked[-1][1]
            asked.set()
            gone.wait(60)
            there.instead.clear()
            there._serve(handler, kind, what)

        pushed = []
        push = threading.Thread(target=lambda: pushed.append(there.after_gap(bob)))
        if again:
            there.instead["state_ids"] = busy
            push.start()
            push.join()
            there.instead.update({key: late})
            del there.instead["state_ids"]
        else:
            there.instead[key] = late
            push.start()
        check(asked.wait(30), f"{how}: it is asked for")
        ok(hs, "DELETE", f"/_synapse/admin/v1/rooms/{urllib.parse.quote(there.room_id, safe='')}", {"purge": True}, operator)
        gone.set()
        if push.is_alive():
            push.join(60)
        # What it had asked for has come in, and what had to wait is off the list.
        time.sleep(4 * RETRY_SECS)
        wait_for(lambda: not left_of(there.room_id), 10)
        check(not left_of(there.room_id), f"{how}: nothing of the room is stored after its deletion ({left_of(there.room_id)}, {str(pushed)[:150]})")
    took = other.after_gap(carl)
    check(took == {} and other.said()[-1:] == ["pushed"], f"another room goes on ({took})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far"], run, f"unchecked_event_retry_secs = {RETRY_SECS}")
