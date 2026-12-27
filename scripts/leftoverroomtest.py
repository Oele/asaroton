#!/usr/bin/env python3
"""What is left of a deleted room goes with the hourly clean-up (tracker #611).

PostgreSQL could hold events of a room that was deleted while they came in. Here they are put there
by hand, for a room that an administrator deleted. The clean-up removes them, and leaves alone a
room of which there is more than events, and one that is here.

Needs what scripts/fedlab.py needs, PostgreSQL and a debug build, which does the clean-up every
second for this. Takes about ten seconds.

Usage: scripts/leftoverroomtest.py [--keep]
"""
import os, time, urllib.parse, uuid

from fedlab import check, postgres_only, query, run_lab, wait_for
from roomadminfedtest import API, admin, ok, room_path

os.environ["ASAROTON_TEST_SHORT_WAITS"] = "1"
SAID = "removed what was left of deleted rooms"


def count(table, room):
    return int(query(f"SELECT count(*) FROM {table} WHERE room_id = '{room}'")[0][0])


def run(hs, _peers):
    _, a = hs.register("alice")
    _, operator = admin(hs)

    def made(name):
        room = ok(hs, "POST", f"{API}/createRoom", {"preset": "public_chat", "name": name}, a)["room_id"]
        say(room, "hello")
        return room

    def say(room, body):
        return ok(hs, "PUT", f"{room_path(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body}, a)["event_id"]

    gone, stays, odd = made("gone"), made("stays"), "!odd:elsewhere.test"
    ok(hs, "DELETE", f"/_synapse/admin/v1/rooms/{urllib.parse.quote(gone, safe='')}", {"purge": True}, operator)
    check(count("events", gone) == 0, "the deletion removes the events of the room")
    before = count("events", stays)
    time.sleep(2)
    check(not hs.log_lines(SAID), "where nothing is left the clean-up says nothing")

    event = lambda n, room: f"({-n}, '$left{n}', '{room}', 'm.room.message', '@bob:elsewhere.test', 1, 1, '{{}}', 1)"
    query("INSERT INTO events (stream_ordering, event_id, room_id, event_type, sender, origin_server_ts, depth, json, received_ts)"
          f" VALUES {event(900001, gone)}, {event(900002, gone)}, {event(900003, odd)};"
          " INSERT INTO event_edges (event_id, prev_event_id) VALUES ('$left900002', '$left900001');"
          f" INSERT INTO missing_events (room_id, event_id, referenced_by) VALUES ('{gone}', '$left900000', '$left900001');"
          " INSERT INTO room_memberships (room_id, user_id, membership, event_id, sender, stream_ordering)"
          f" VALUES ('{odd}', '@bob:elsewhere.test', 'leave', '$left900003', '@bob:elsewhere.test', 1)")
    check(wait_for(lambda: count("events", gone) == 0, 15), "events of a room that is not here are removed")
    check(count("missing_events", gone) == 0, "and what they lacked")
    check(query("SELECT count(*) FROM event_edges WHERE event_id = '$left900002'") == [["0"]], "and what they build on")
    check(wait_for(lambda: hs.log_lines(SAID), 5) and "rooms=1" in hs.log_lines(SAID)[0], f"the log says so ({hs.log_lines(SAID)})")
    time.sleep(2)
    check(count("events", odd) == 1 and count("room_memberships", odd) == 1, "a room of which there is a member is left alone")
    check(len(hs.log_lines(SAID)) == 1, "the log says it once")
    check(count("events", stays) == before, "all of a room that is here stays")
    said = say(stays, "still here")
    r = ok(hs, "GET", f"{room_path(stays)}/messages?dir=b&limit=1", token=a)
    check([e["event_id"] for e in r["chunk"]] == [said], "and it goes on")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    postgres_only("the other databases store no event of a room that is not there")
    run_lab(["far"], run)
