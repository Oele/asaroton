#!/usr/bin/env python3
"""A new name or picture comes in all rooms of the user, also when the server is stopped halfway.

The request notes it with the profile and sends it to the rooms at once; a worker does what is left.
Bob is in 150 rooms of Alice:

  * the server is killed while it sends his new name. After the next start all rooms have it, each
    by one event;
  * so it goes with a picture, when the server is told to stop;
  * a second name while the first is still being sent: all rooms end with the second;
  * a room where he may not send state gets it too. One whose policy server refuses it does not,
    and holds nothing up;
  * a name that changes while a join is being stored reaches that room as well, also when the join
    goes through another server that takes a while. When it did not change, nothing is sent;
  * a room that cannot be written to for a while gets it later. A name that he chose for one other
    room alone meanwhile stays. After two days and some tries it is left at that, with a line in the
    log;
  * a database that is away for some seconds (PostgreSQL), or fails (the others), only delays it;
  * an account that is erased leaves its rooms, and sends no other event to them.

Needs what scripts/fedlab.py needs. Takes about two minutes.

Usage: scripts/newnametest.py [--keep]     (--keep leaves the work directory and database)
"""
import signal
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from fedlab import BACKEND, base, changed, check, create_trigger, drop_trigger, failure, psql, run_lab, sql_json, wait_for
from redactionordertest import API, q
from roomadminfedtest import admin, ok
from slowjointest import Room, serve_joins

ROOMS = 150
MEMBER = "m.room.member"


def scenario(hs, peers):
    ps = peers["ps"]
    ps.policy_mode = "sign"
    _, access = admin(hs)
    _, a = hs.register("alice")
    bob, b = hs.register("bob")
    pool = ThreadPoolExecutor(8)

    def at(room):
        return f"{API}/rooms/{q(room)}"

    def new_room(*members, **more):
        room = ok(hs, "POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11", **more}, a)["room_id"]
        for token in members:
            ok(hs, "POST", f"{API}/join/{q(room)}", {}, token)
        return room

    def shown(column="display_name"):
        """How many of Bob's rooms have what for a name."""
        rows = hs.query(f"SELECT {column}, count(*) FROM room_memberships WHERE user_id = '{bob}' AND membership = 'join' GROUP BY {column}")
        return Counter({value: int(count) for value, count in rows})

    def events(key, value):
        """How many of his member events have this, and in how many rooms."""
        found = sql_json("json", "content", key)
        return [int(n) for n in hs.query(f"SELECT count(*), count(DISTINCT room_id) FROM events WHERE event_type = '{MEMBER}' AND state_key = '{bob}' AND {found} = '{value}'")[0]]

    def name_in(room, user=bob):
        return ok(hs, "GET", f"{at(room)}/state/{MEMBER}/{q(user)}", token=a).get("displayname")

    def unfinished():
        return [user for user, in hs.query("SELECT user_id FROM unfinished_profiles")]

    def put(field, value):
        try:
            return hs.req("PUT", f"{API}/profile/{q(bob)}/{field}", {field: value}, b)[0]
        except OSError as error:
            return type(error).__name__

    def halfway(field, value, count):
        """Begins a change, and returns when some of the rooms have it, with the thread of it."""
        thread = threading.Thread(target=put, args=(field, value))
        thread.start()
        column = "display_name" if field == "displayname" else field
        assert wait_for(lambda: shown(column)[value] >= count, 30, 0.005), shown(column)
        return thread

    rooms = list(pool.map(lambda _: new_room(b), range(ROOMS)))
    for how, field, value in ((signal.SIGKILL, "displayname", "Robert"), (signal.SIGTERM, "avatar_url", "mxc://hs.test/robert")):
        print(f"\n== {how.name} while a new {field} is sent")
        column = "display_name" if field == "displayname" else field
        thread = halfway(field, value, 3)
        hs.proc.send_signal(how)
        began = time.monotonic()
        hs.proc.wait(30)
        took, hs.proc = time.monotonic() - began, None
        thread.join()
        done = shown(column)[value]
        check(0 < done < ROOMS and took < 8, f"the server ends in the middle, with {done} of {ROOMS} rooms done ({took:.1f} s)")
        hs.start()
        there = wait_for(lambda: shown(column)[value] == ROOMS, 30, 0.2)
        check(there, f"after the next start all have it ({shown(column)[value]})")
        got = events(field, value)
        check(got == [ROOMS, ROOMS], f"each by one event ({got[0]} in {got[1]} rooms)")
        check(wait_for(lambda: unfinished() == [], 5), "nothing is left to be done")

    print("\n== a second name while the first is sent")
    thread = halfway("displayname", "First", 3)
    st = put("displayname", "Second")
    thread.join()
    got = events("displayname", "First")
    check(st == 200 and shown() == {"Second": ROOMS}, f"all rooms have the second when that request is answered ({st}, {dict(shown())})")
    check(0 < got[0] < ROOMS and got[0] == got[1], f"those that did not have the first yet never get it ({got[0]} did)")
    got = events("displayname", "Second")
    check(got == [ROOMS, ROOMS] and unfinished() == [], f"and the second comes once in each ({got[0]} in {got[1]} rooms)")

    print("\n== rooms with rules")
    quiet = new_room(b, power_level_content_override={"state_default": 100, "events": {MEMBER: 100}, "events_default": 100})
    guarded = new_room(b)
    ps.join(hs.fed, guarded, "warden")
    ok(hs, "PUT", f"{at(guarded)}/state/m.room.policy/", ps.policy_content(), a)
    ps.policy_mode = "refuse"
    st = put("displayname", "Rob")
    check(st == 200 and name_in(quiet) == "Rob", f"one where nobody else may send anything gets the name ({st}, {name_in(quiet)})")
    check(shown() == {"Rob": ROOMS + 1, "Second": 1} and name_in(guarded) == "Second", f"one whose policy server refuses it does not ({dict(shown())})")
    check(unfinished() == [], "that is no reason to try it again")

    print("\n== a new name during a join")
    dan, d = hs.register("dan")
    ps.policy_mode, ps.policy_hang, asked = "hang", 2, len(ps.policy_asked())
    joining = threading.Thread(target=hs.req, args=("POST", f"{API}/join/{q(guarded)}", {}, d))
    joining.start()
    assert wait_for(lambda: len(ps.policy_asked()) > asked, 5)
    before = [m for m in ok(hs, "GET", f"{at(guarded)}/joined_members", token=a)["joined"] if m == dan]
    st = hs.req("PUT", f"{API}/profile/{q(dan)}/displayname", {"displayname": "Daniel"}, d)[0]
    joining.join()
    check(not before and st == 200 and name_in(guarded, dan) == "Daniel", f"comes in the room that is joined ({st}, {name_in(guarded, dan)})")

    print("\n== a new name during a join through another server")
    ps.policy_mode = "sign"
    far = peers["far"]
    there = {name: Room(far, name) for name in ("same", "renamed", "failing")}
    joins, gate, _ = serve_joins(far, {room.id: room for room in there.values()})

    def names_sent(room):
        """The names in Dan's member events as this server has them, and the last as the other server got it."""
        found = sql_json("json", "content", "displayname")
        here = [name for name, in hs.query(f"SELECT {found} FROM events WHERE event_type = '{MEMBER}' AND state_key = '{dan}' AND room_id = '{room.id}' ORDER BY stream_ordering")]
        got = [pdu["content"].get("displayname") for request in far.requests() for pdu in request["body"]["pdus"] if pdu["room_id"] == room.id and pdu.get("state_key") == dan]
        return here, got[-1:]

    def join_far(name, meanwhile=None):
        asked = len(joins)
        gate.clear()
        path = f"{API}/join/{q(there[name].id)}?via={q(far.name)}"
        answers = []
        thread = threading.Thread(target=lambda: answers.append(hs.req("POST", path, {}, d)[0]))
        thread.start()
        assert wait_for(lambda: len(joins) > asked, 10)
        if meanwhile:
            meanwhile()
        gate.set()
        thread.join()
        return answers

    rename = lambda name: ok(hs, "PUT", f"{API}/profile/{q(dan)}/displayname", {"displayname": name}, d)
    st = join_far("same")
    got = names_sent(there["same"])
    check(st == [200] and got == (["Daniel"], []), f"nothing is sent when it is the same ({st}, {got})")
    st = join_far("renamed", lambda: rename("Danny"))
    check(wait_for(lambda: names_sent(there["renamed"]) == (["Daniel", "Danny"], ["Danny"]), 10), f"the room gets the new one ({st}, {names_sent(there['renamed'])})")
    column = "room_id" if BACKEND != "mysql" else "room_pk"
    if BACKEND != "postgres":
        def fail():
            rename("Dan")
            # The second member event of Dan in one room, of those that have one.
            create_trigger("no_second", "AFTER INSERT", "events", f"NEW.event_type = '{MEMBER}' AND NEW.state_key = '{dan}' AND (SELECT count(*) FROM {base('events')} WHERE event_type = '{MEMBER}' AND state_key = '{dan}' AND {column} = NEW.{column}) = 2", failure("not now"))

        st = join_far("failing", fail)
        got = names_sent(there["failing"])
        check(st == [200] and got == (["Danny"], []) and unfinished() == [dan], f"a failure does not undo the join, and is noted ({st}, {got})")
        drop_trigger("no_second", "events")
        check(wait_for(lambda: names_sent(there["failing"])[0] == ["Danny", "Dan"] and unfinished() == [], 60, 0.5), f"the worker sends it then ({names_sent(there['failing'])})")

    print("\n== a room that cannot be written to for a while")
    ps.policy_mode, ps.policy_refusal_status = "refuse", 503
    st = put("displayname", "Bobby")
    check(st == 200 and shown() == {"Bobby": ROOMS + 1, "Second": 1}, f"the others have the name when the request is answered ({st}, {dict(shown())})")
    check(unfinished() == [bob], "the one is not forgotten")
    ok(hs, "PUT", f"{at(rooms[0])}/state/{MEMBER}/{q(bob)}", {"membership": "join", "displayname": "Bob of room 0"}, b)
    ps.policy_mode = "sign"
    check(wait_for(lambda: name_in(guarded) == "Bobby", 90, 0.5), f"it gets the name when it can be written to ({name_in(guarded)})")
    check(wait_for(lambda: unfinished() == [], 5) and name_in(rooms[0]) == "Bob of room 0", f"a name that was chosen for one room since then stays ({name_in(rooms[0])})")
    got = events("displayname", "Bobby")
    check(got == [ROOMS + 2, ROOMS + 2], f"nothing is sent twice ({got[0]} in {got[1]} rooms)")
    ps.policy_mode = "refuse"
    put("displayname", "Bert")
    changed(f"UPDATE {base('unfinished_profiles')} SET since_ts = since_ts - 172800000")
    check(wait_for(lambda: unfinished() == [], 120, 0.5) and name_in(guarded) == "Bobby", "after two days and some tries it is left at that")
    lines = hs.log_lines("not tried again")
    check(len(lines) == 1 and " WARN " in lines[0] and guarded in lines[0], f"which the log says, for that room ({len(lines)})")
    check(name_in(rooms[0]) == "Bert", "and a new name takes the place of the one for one room")
    ps.policy_mode = "sign"

    print("\n== a database that is away for some seconds")
    here = ROOMS + 2
    if BACKEND == "postgres":
        thread = halfway("displayname", "Bertie", 3)
        psql(f"ALTER DATABASE {hs.database} ALLOW_CONNECTIONS false")
        psql(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{hs.database}'")
        time.sleep(4)
        psql(f"ALTER DATABASE {hs.database} ALLOW_CONNECTIONS true")
    else:
        last = int(hs.query("SELECT max(stream_ordering) FROM events")[0][0])
        create_trigger("no_names", "AFTER INSERT", "events", f"NEW.stream_ordering > {last + 20}", failure("away for now"))
        thread = threading.Thread(target=put, args=("displayname", "Bertie"))
        thread.start()
        thread.join()
        done = shown()["Bertie"]
        check(0 < done < here and unfinished() == [bob], f"the rest of the rooms did not get the name ({here - done})")
        drop_trigger("no_names", "events")
    check(wait_for(lambda: shown() == {"Bertie": here}, 90, 0.5), f"the rooms get the name when it is back ({dict(shown())})")
    thread.join()
    check(wait_for(lambda: unfinished() == [], 5), "and nothing is left to be done")

    print("\n== an erasure")
    cas, c = hs.register("cas")
    for room in rooms[:20]:
        ok(hs, "POST", f"{API}/join/{q(room)}", {}, c)
    ok(hs, "PUT", f"{API}/profile/{q(cas)}/displayname", {"displayname": "Cas"}, c)
    ok(hs, "POST", f"/_synapse/admin/v1/deactivate/{q(cas)}", {"erase": True}, access)
    kinds = hs.query(f"SELECT {sql_json('json', 'content', 'membership')}, count(*) FROM events WHERE event_type = '{MEMBER}' AND state_key = '{cas}' GROUP BY 1 ORDER BY 1")
    check(kinds == [["join", "40"], ["leave", "20"]], f"the rooms are left, and get no event without the name before that ({kinds})")
    check(wait_for(lambda: unfinished() == [], 5), "nothing is left to be done")


if __name__ == "__main__":
    run_lab(["ps", "far"], scenario)
