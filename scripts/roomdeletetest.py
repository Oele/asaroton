#!/usr/bin/env python3
"""When an administrator deletes a room, the other servers hear that our users left it.

Deleting a room makes its local members leave and then removes everything there is of it, and that
took along what was queued for the other servers: they kept our users as members and went on
sending the room's events here (tracker #565). What is queued is now kept, with the events
themselves, until it has gone out.

The lab: Alice, Bob and Carol on the homeserver, in a room with a user of each of two mock servers
and Zoe on a second Asaroton.

  1. One mock server answers 503 and the second Asaroton is off when Alice writes a last message
     and the room is deleted. The call does not wait for them, and nothing of the room is left but
     what is queued. The mock server that answers gets three leaves.
  2. After a restart of the homeserver the other two come back. The mock server gets the message
     and the leaves, the same events that the first one got. The second Asaroton takes them in: the
     three are no members any more, and the room goes on there.
  3. A room is deleted while the database refuses to write to the queues for a few seconds: the
     deletion waits for that, and the leave goes out. (PostgreSQL and MySQL.)
  4. A room with a long history of state changes is deleted in a moment, not in minutes in
     which, on SQLite, nothing else is written (tracker #643).

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/roomdeletetest.py [--keep]
"""
import json, time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from fanoutcrashtest import Inbox, refuse_queueing
from fedlab import BACKEND, Peer, base, check, drop_trigger, run_pair, wait_for
from roomadminfedtest import API, admin, ok, room_path

LEAVES = ["leave @alice", "leave @bob", "leave @carol"]
answers, silent = Peer("answers"), Peer("silent")
GROUPS = 20_000


def many_state_groups(hs, room):
    """Gives the room GROUPS state groups, each based on the one before it, as if it had known as
    many changes of its state."""
    table = base("state_groups", hs)
    last = int(hs.query(f"SELECT max(id) FROM {table}")[0][0]) + 1
    key, value = ("room_pk", f"(SELECT id FROM {base('rooms', hs)} WHERE room_id = '{room}')") if BACKEND == "mysql" else ("room_id", f"'{room}'")
    deep = "SET SESSION cte_max_recursion_depth = 100000; " if BACKEND == "mysql" else ""
    hs.query(f"""{deep}INSERT INTO {table} (id, {key}, prev_group)
        WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {GROUPS})
        SELECT {last} + i, {value}, CASE WHEN i > 1 THEN {last} + i - 1 END FROM n ORDER BY i""")
    if BACKEND == "postgres":
        hs.query(f"SELECT setval('state_groups_id_seq', {last + GROUPS})")


def run(hs, second):
    for peer in (answers, silent):
        peer.destination = hs.name
    quick, slow = Inbox(answers), Inbox(silent)
    _, operator = admin(hs)
    tokens = [hs.register(name)[1] for name in ("alice", "bob", "carol")]
    zoe, z = second.register("zoe")

    def create(*members):
        room = ok(hs, "POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11"}, tokens[0])["room_id"]
        for token in members:
            ok(hs, "POST", f"{API}/join/{quote(room, safe='')}", {}, token)
        return room

    def delete(room):
        began = time.monotonic()
        done = ok(hs, "DELETE", f"/_synapse/admin/v1/rooms/{quote(room, safe='')}", {}, operator)
        return time.monotonic() - began, sorted(user.split(":")[0] for user in done["kicked_users"])

    def left_of(room):
        """The tables that still have something of the room."""
        tables = ("rooms", "events", "current_state_events", "room_memberships")
        return [t for t in tables if hs.query(f"SELECT count(*) FROM {t} WHERE room_id = '{room}'")[0][0] != "0"]

    print("-- a room is deleted while two of its servers are away")
    room = create(*tokens[1:])
    answers.join(hs.fed, room, "anna")
    silent.join(hs.fed, room, "sam")
    ok(second, "POST", f"{API}/join/{quote(room, safe='')}?server_name={quote(hs.name)}", {}, z)
    ok(hs, "PUT", room_path(room) + "/send/m.room.message/first", {"msgtype": "m.text", "body": "first"}, tokens[0])
    assert wait_for(lambda: "first" in quick.names() and "first" in slow.names(), 15)
    seen = lambda: second.req("GET", room_path(room) + "/messages?dir=b&limit=5", None, z)[1].get("chunk", [])
    assert wait_for(lambda: any(e["content"].get("body") == "first" for e in seen()), 15)
    second.stop()
    slow.down = True
    ok(hs, "PUT", room_path(room) + "/send/m.room.message/last", {"msgtype": "m.text", "body": "last"}, tokens[1])
    had = len(quick.names()), len(slow.names())
    took, kicked = delete(room)
    check(kicked == ["@alice", "@bob", "@carol"] and took < 10, f"the call has made all three leave, in {took:.1f} s")
    check(left_of(room) == [], f"and nothing of the room is left ({left_of(room)})")
    wait_for(lambda: len(quick.names()) >= had[0] + 3, 10)
    got = [n for n in quick.names()[had[0]:] if n != "last"]
    check(sorted(got) == LEAVES, f"the server that answers gets the three leaves ({got})")

    print("-- after a restart they come back")
    hs.stop()
    hs.start()
    slow.down = False
    second.start()
    wait_for(lambda: len(slow.names()) >= had[1] + 4, 60)
    time.sleep(1)
    got = slow.names()[had[1]:]
    check(got[:1] == ["last"] and sorted(got[1:]) == LEAVES, f"the other one gets what it missed, in order ({got})")
    text = lambda events: {json.dumps(e, sort_keys=True) for e in events}
    check(len(got) == 4 and text(slow.events[had[1]:]) <= text(quick.events), "the same events as the first one got")

    def members():
        st, r = second.req("GET", room_path(room) + "/joined_members", None, z)
        return sorted(user.split(":")[0] for user in r["joined"]) if st == 200 else r

    wait_for(lambda: members() == ["@anna", "@sam", "@zoe"], 60)
    check(members() == ["@anna", "@sam", "@zoe"], f"the second Asaroton has only the others as members ({members()})")
    ok(second, "PUT", room_path(room) + "/send/m.room.message/on", {"msgtype": "m.text", "body": "on"}, z)
    check(any(e["content"].get("body") == "last" for e in seen()), "and the last message, and the room goes on there")
    rows = lambda: hs.query("SELECT count(*) FROM federation_outbox")[0][0]
    check(wait_for(lambda: rows() == "0", 20), f"nothing is queued any more ({rows()} rows)")

    if BACKEND != "sqlite":
        print("-- the leave cannot be queued at once")
        room = create()
        answers.join(hs.fed, room, "anna")
        had = len(quick.names())
        refuse_queueing(hs)
        with ThreadPoolExecutor(1) as pool:
            deletion = pool.submit(delete, room)
            time.sleep(2)
            waits = not deletion.done()
            drop_trigger("no_queueing", "federation_outbox", hs)
            took, _ = deletion.result()
        wait_for(lambda: len(quick.names()) > had, 10)
        check(waits and quick.names()[had:] == ["leave @alice"], f"the deletion waits for it, {took:.1f} s, and it goes out ({quick.names()[had:]})")
        check(left_of(room) == [], "and nothing of the room is left")

    print("-- a room that has known many states")
    room = create()
    many_state_groups(hs, room)
    took, _ = delete(room)
    groups = hs.query(f"SELECT count(*) FROM state_groups WHERE room_id = '{room}'")[0][0]
    check(took < 10 and left_of(room) == [] and groups == "0", f"it is gone in {took:.1f} s, with its {GROUPS} state groups ({groups} left)")


if __name__ == "__main__":
    run_pair(run, hs1_peers=(answers, silent))
