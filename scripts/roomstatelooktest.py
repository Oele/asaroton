#!/usr/bin/env python3
"""The one look at whether the state of the rooms here is what another server has (tracker #611).

Rooms with a mock server that has more in their state than was sent, the same, or less, and rooms
of which it does not answer or may not be asked. The log has a line for each room in which it has
more, with the types of those events and no names, and at the end the numbers. No room changes, and
nothing that was read for it is stored. The look waits while background work is paused, takes one
room at a time, and is not taken twice.

Needs what scripts/fedlab.py needs and a debug build, which waits a second where the look takes
minutes to start and seconds between two rooms. Takes about half a minute.

Usage: scripts/roomstatelooktest.py [--keep]
"""
import os, time, uuid

from fedlab import RoomThere, base, changed, check, query, run_lab, wait_for
from roomadminfedtest import API, admin, ok, room_path

os.environ["ASAROTON_TEST_SHORT_WAITS"] = "1"
ENABLED = "/_synapse/admin/v1/background_updates/enabled"
MORE = "another server has more in the state of a room than this one"
DONE = "the state of the rooms was compared with what other servers have"


def no(status, errcode):
    return lambda handler: handler.answer(status, {"errcode": errcode, "error": "mock"})


def job():
    return query("SELECT phase, item_count, mismatches FROM background_jobs WHERE job_name = 'room_state_look'")[0]


def run(hs, peers):
    far = peers["far"]
    _, a = hs.register("alice")
    _, operator = admin(hs)
    check(wait_for(lambda: job() == ["complete", "0", "0"], 20), f"a new server has nothing to look at: {job()}")

    rooms, newest = {}, {}

    def made(what):
        there, bob, mal = RoomThere.made(far, hs, a, "bob", "mal")
        rooms[what] = there
        return there, bob, mal

    def last(what, user, more, prevs=None):
        """The newest event of the mock server in a room: it says that it had `more` before it."""
        there = rooms[what]
        event = newest[what] = there.say(user, "the last", prevs)
        there.before[event] = {**there.before[event], **more}
        check(there.push(event) == {}, f"{what}: an event of the other server is taken in")

    there, bob, mal = made("lacks a ban")
    known = there.last
    ban = there.member(bob, "ban", mal)
    last("lacks a ban", bob, {("m.room.member", mal): ban}, [known])

    there, bob, mal = made("refused")
    known = there.last
    topic = there.write(mal, "m.room.topic", {"topic": "not hers to set"}, state_key="")
    there.push(topic)
    last("refused", bob, {("m.room.topic", ""): topic}, [known])

    there, bob, _ = made("cannot be read")
    known = there.last
    name = there.write(bob, "m.room.name", {"name": "kept to itself"}, state_key="")
    there.instead[("event", name)] = no(404, "M_NOT_FOUND")
    last("cannot be read", bob, {("m.room.name", ""): name}, [known])

    there, bob, _ = made("the same")
    last("the same", bob, {})
    ok(hs, "PUT", f"{room_path(there.room_id)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "later"}, a)

    there, bob, _ = made("has less")
    old = there.state[("m.room.topic", "")]
    ok(hs, "PUT", f"{room_path(there.room_id)}/state/m.room.topic/", {"topic": "new"}, a)
    there.look()
    last("has less", bob, {("m.room.topic", ""): old})

    there, bob, _ = made("does not answer")
    last("does not answer", bob, {})
    there.instead["state_ids"] = no(503, "M_UNKNOWN")

    there, bob, _ = made("may not be asked")
    last("may not be asked", bob, {})
    ok(hs, "PUT", f"{room_path(there.room_id)}/state/m.room.server_acl/", {"allow": ["*"], "deny": ["127.0.0.1"], "allow_ip_literals": True}, a)

    ok(hs, "POST", f"{API}/createRoom", {"name": "nobody else"}, a)
    before = {what: there.here() for what, there in rooms.items()}
    events = query("SELECT count(*) FROM events")
    for there in rooms.values():
        there.asked.clear()
    asked = lambda: [(at, what, event) for what, there in rooms.items() for kind, event, at in there.asked if kind == "state_ids"]

    ok(hs, "POST", ENABLED, {"enabled": False}, operator)
    hs.stop()
    check(changed(f"UPDATE {base('background_jobs')} SET phase = 'queued' WHERE job_name = 'room_state_look'") == 1, "the look is to be taken")
    hs.start()
    time.sleep(4)
    check(not asked(), "nobody is asked while background work is paused")
    ok(hs, "POST", ENABLED, {"enabled": True}, operator)
    check(wait_for(lambda: job()[0] == "complete", 60, step=0.2), f"the look is done: {job()}")

    check(job()[1:] == ["5", "2"], f"five rooms were compared, and two differ: {job()}")
    done = hs.log_lines(DONE)
    check(len(done) == 2 and "looked_at=5 skipped=2 different=2 unclear=1" in done[-1], f"the log has the numbers ({done[-1:]})")
    lines = {what: [line for line in hs.log_lines(MORE) if there.room_id in line] for what, there in rooms.items()}
    for what, *parts in (("lacks a ban", 'lacking={"m.room.member (ban)": 1}', "refused={}", "unread=0"),
                         ("refused", "lacking={}", 'refused={"m.room.topic": 1}', "unread=0"),
                         ("cannot be read", "lacking={}", "refused={}", "unread=1")):
        check(len(lines[what]) == 1 and all(part in lines[what][0] for part in parts), f"{what}: the log says it ({lines[what]})")
        check(not any(user in line for line in lines[what] for user in ("@bob", "@mal", "@alice")), f"{what}: without names")
    for what in ("the same", "has less", "does not answer", "may not be asked"):
        check(not lines[what], f"{what}: no line in the log ({lines[what]})")

    times = sorted(asked())
    check(sorted((what, event) for _, what, event in times) == sorted((what, newest[what]) for what in rooms if what != "may not be asked"),
          f"each room is asked about once, at the newest event of that server ({[(what, event == newest[what]) for _, what, event in times]})")
    check(all(later[0] - earlier[0] > 0.9 for earlier, later in zip(times, times[1:])), "one after the other, with a pause")
    check({what: there.here() for what, there in rooms.items()} == before, "no room has changed")
    check(query("SELECT count(*) FROM events") == events and not query(f"SELECT 1 FROM events WHERE event_id = '{ban}'"), "nothing that was read is stored")

    hs.stop()
    hs.start()
    time.sleep(4)
    check(len(asked()) == len(times) and len(hs.log_lines(DONE)) == 2, "a restart does not do it again")


if __name__ == "__main__":
    run_lab(["far"], run)
