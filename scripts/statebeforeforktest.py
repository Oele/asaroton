#!/usr/bin/env python3
"""The state before a state event that comes after a fork.

Two servers that send at the same moment leave a room with two last events, and the next event
names both. If that one is a state event, the state before it is of no single earlier event: it is
kept as a state of its own. On a throwaway server with a mock homeserver whose user may set the
topic, once for a topic set here and once for one set there:

  * `/state_ids` and `/state` at that event give the room's state before it: all of it, with the
    topic that it replaces and without the event itself;
  * clients get the old topic with the new one (`prev_content`);
  * the ordinary topic after it, without a fork, does the same.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/statebeforeforktest.py
"""
import time, urllib.parse

from fedlab import check, query, run_lab, signed_event, wait_for


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    bob = f"@bob:{far.name}"
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {
        "preset": "public_chat", "room_version": "11", "topic": "first",
        "power_level_content_override": {"users": {alice: 100, bob: 50}}}, a)
    assert st == 200, (st, r)
    room = r["room_id"]
    far.join(hs.fed, room, "bob")
    st, state = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/state", None, a)
    ids = {(e["type"], e["state_key"]): e["event_id"] for e in state}
    auth = [ids[("m.room.create", "")], ids[("m.room.power_levels", "")], ids[("m.room.member", bob)]]
    depth = iter(range(100, 1000, 10))

    def ends():
        return sorted(row[0] for row in query(f"SELECT event_id FROM forward_extremities WHERE room_id = '{room}'"))

    def push(kind, content, prev, **more):
        event_id, ev = signed_event(far.name, far.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": bob, "content": content, "prev_events": prev,
            "auth_events": auth, "depth": next(depth), "origin_server_ts": int(time.time() * 1000), **more})
        st, r = far.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}",
                        {"origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [ev], "edus": []})
        assert r["pdus"].get(event_id) == {}, (st, r)
        return event_id

    def fork():
        """Two messages of Bob after the same event."""
        last = ends()
        both = [push("m.room.message", {"msgtype": "m.text", "body": body}, last) for body in ("one", "two")]
        check(wait_for(lambda: ends() == sorted(both), 5), "the room has two last events")
        return both

    def set_here(topic):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/m.room.topic/", {"topic": topic}, a)
        assert st == 200, (st, r)
        return r["event_id"]

    current = dict(ids)

    def look(what, event_id, old):
        """What this server says of the state before the topic `event_id`, which replaced `old`."""
        before = set(current.values())
        st, r = far.fed(hs.fed, "GET", f"/_matrix/federation/v1/state_ids/{q(room)}?event_id={q(event_id)}")
        got = set(r.get("pdu_ids", []))
        check(st == 200 and got == before, f"{what}: /state_ids has the state before it ({st}, missing {len(before - got)}, extra {len(got - before)})")
        check(current[("m.room.create", "")] in r.get("auth_chain_ids", []), f"{what}: with its auth chain")
        st, r = far.fed(hs.fed, "GET", f"/_matrix/federation/v1/state/{q(room)}?event_id={q(event_id)}")
        topics = [e["content"]["topic"] for e in r.get("pdus", []) if e["type"] == "m.room.topic"]
        check(st == 200 and topics == [old] and len(r["pdus"]) == len(before), f"{what}: /state has the topic it replaced ({st}, {topics})")
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=5", None, a)
        shown = next((e.get("unsigned", {}).get("prev_content") for e in r["chunk"] if e["event_id"] == event_id), None)
        check((shown or {}).get("topic") == old, f"{what}: clients get the old topic with it ({shown})")
        current[("m.room.topic", "")] = event_id

    fork()
    look("set here after a fork", set_here("second"), "first")
    look("set here in a row", set_here("third"), "second")
    look("set there after a fork", push("m.room.topic", {"topic": "fourth"}, fork(), state_key=""), "third")
    look("set there in a row", push("m.room.topic", {"topic": "fifth"}, ends(), state_key=""), "fourth")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far"], run)
