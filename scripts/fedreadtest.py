#!/usr/bin/env python3
"""Federation readers that take an event ID from the caller hand out only what the caller may
see (tracker #98).

- `/event/{eventId}` applies history visibility as backfill and `/get_missing_events` do: in a
  room with `joined` visibility, a message sent before the mock server's user joined comes back
  redacted, one sent after in full.
- `/event_auth/{roomId}/{eventId}` answers only for an event in `roomId`: the mock server, a
  member of one room, cannot read the auth chain of an event in another room it is not in.
- `/timestamp_to_event/{roomId}` passes over what the mock server may not see, up to a number of
  events, and a user here does not get what another server names if they may not see it.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/fedreadtest.py [--keep]
"""
import re
import urllib.parse
import uuid

from fedlab import check, run_lab

q = urllib.parse.quote


def run(hs, peers):
    mock = peers["mock"]
    alice, token = hs.register("alice")

    def room(visibility):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, token)
        assert st == 200, r
        rid = r["room_id"]
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(rid)}/state/m.room.history_visibility/",
                       {"history_visibility": visibility}, token)
        assert st == 200, r
        return rid

    def say(rid, body):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(rid)}/send/m.room.message/{uuid.uuid4().hex}",
                       {"msgtype": "m.text", "body": body}, token)
        assert st == 200, r
        return r["event_id"]

    shared = room("joined")
    before = say(shared, "said before the mock server was here")
    mock.join(hs.fed, shared, "bob")
    after = say(shared, "said after bob joined")
    other = room("shared")
    elsewhere = say(other, "in a room the mock server is not in")

    def event(eid):
        st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/event/{q(eid)}", None)
        pdus = r.get("pdus", []) if isinstance(r, dict) else []
        return st, (pdus[0].get("content", {}) if pdus else None)

    st, content = event(before)
    check(st == 200 and content == {}, f"/event of a message from before the join, in a 'joined' room: redacted ({st}, {content})")
    st, content = event(after)
    check(st == 200 and (content or {}).get("body") == "said after bob joined", f"/event of a message after the join: in full ({st})")
    st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/event/{q(elsewhere)}", None)
    check(st == 403, f"/event of a message in a room the mock server is not in: refused ({st})")

    st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/event_auth/{q(shared)}/{q(after)}", None)
    check(st == 200 and len(r.get("auth_chain", [])) >= 3, f"/event_auth for an event in the shared room: its auth chain ({st}, {len(r.get('auth_chain', []))} events)")
    st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/event_auth/{q(shared)}/{q(elsewhere)}", None)
    check(st == 404 and not r.get("auth_chain"),
          f"/event_auth naming the shared room but an event of another room: 404, no auth chain ({st}, {len(r.get('auth_chain', []))} events)")

    def told(who, event):
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(shared)}/event/{q(event)}", None, who)
        return r["origin_server_ts"]

    def near(ts, direction):
        st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/timestamp_to_event/{q(shared)}?ts={ts}&dir={direction}", None)
        return st, r.get("event_id")

    state = {(e["type"], e["state_key"]): e["event_id"] for e in hs.req("GET", f"/_matrix/client/v3/rooms/{q(shared)}/state", None, token)[1]}
    joined, closed = state["m.room.member", f"@bob:{mock.name}"], state["m.room.history_visibility", ""]
    check(near(told(token, after), "f") == (200, after), "/timestamp_to_event: a message after the join is found")
    st, found = near(told(token, before), "f")
    check((st, found) == (200, joined), f"one from before it is not, but the join ({st}, {found == joined})")
    st, found = near(told(token, before), "b")
    check((st, found) == (200, closed), f"nor going back, but the event that closed the room ({st}, {found == closed})")

    carol, c = hs.register("carol")
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(shared)}", {}, c)
    assert st == 200, r
    said = say(shared, "for carol too")
    asked = []

    def moment(handler, m):
        asked.append(m)
        handler.answer(200, {"event_id": after, "origin_server_ts": told(token, after)})

    mock.routes.append((re.compile(r"/_matrix/federation/v1/timestamp_to_event/"), moment))
    ts = told(token, after) - 1
    find = lambda who: hs.req("GET", f"/_matrix/client/v1/rooms/{q(shared)}/timestamp_to_event?ts={ts}&dir=f", None, who)[1].get("event_id")
    here = {e["state_key"]: e["event_id"] for e in hs.req("GET", f"/_matrix/client/v3/rooms/{q(shared)}/state", None, token)[1] if e["type"] == "m.room.member"}
    check(find(token) in (after, joined) and find(c) == here[carol] and asked, f"who joined later does not get the event that another server names, but their own join ({len(asked)} asked)")

    # The other way round: what another server names is nearer, and by somebody she ignores.
    dave, d = hs.register("dave")
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(shared)}", {}, d)
    assert st == 200, r
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(shared)}/send/m.room.message/d", {"msgtype": "m.text", "body": "noise"}, d)
    after, wanted = r["event_id"], say(shared, "after the noise")
    ts = told(token, after) - 1
    named = len(asked)
    check(find(c) == after and len(asked) > named, "she gets the event of somebody that another server names")
    st, r = hs.req("PUT", f"/_matrix/client/v3/user/{q(carol)}/account_data/m.ignored_user_list", {"ignored_users": {dave: {}}}, c)
    assert st == 200, r
    named = len(asked)
    check(find(c) == wanted and len(asked) > named, "and once she ignores them the one after it, also if another server names theirs")

    crowd = room("joined")
    many = [say(crowd, str(n)) for n in range(110)]
    mock.join(hs.fed, crowd, "bob")
    shared = crowd
    st, found = near(told(token, many[50]), "f")
    check(st == 200 and found not in many, f"sixty hidden messages are passed over ({st})")
    st, found = near(told(token, many[0]), "f")
    check(st == 404, f"and after a hundred the search ends ({st})")


if __name__ == "__main__":
    run_lab(["mock"], run)
