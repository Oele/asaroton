#!/usr/bin/env python3
"""A server that the room's ACL denies is kept out of every federation endpoint for that room.

`m.room.server_acl` was applied to incoming events and EDUs and to what goes out, but not to the
requests that read a room or ask to change a membership: a denied server that still had a member
in the room could go on reading its state and history (tracker #450, found with Sytest). The
spec lists the endpoints that MUST be protected ("Server Access Control Lists" in the
server-server API). In a room with a member on a mock server (named 127.0.0.1:PORT):

  * before the ACL, none of them is refused because of one, and those that read the room answer;
  * with "127.0.0.1" denied each gives 403 M_FORBIDDEN, whatever its body;
  * another room without an ACL still answers the same server;
  * once the ACL allows the server again, so do the endpoints.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/aclendpointstest.py [--keep]     (--keep leaves the work directory and database)
"""
import urllib.parse

from fedlab import check, run_lab

REFUSED = "access control list"


def q(text):
    return urllib.parse.quote(text, safe="")


def scenario(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")

    def make_room():
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
        assert st == 200, r
        return r["room_id"], remote.join(hs.fed, r["room_id"], "bob")

    room, bob = make_room()
    other, _ = make_room()
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m1", {"msgtype": "m.text", "body": "hello"}, a)
    assert st == 200, r
    event = r["event_id"]
    v1, v2 = "/_matrix/federation/v1", "/_matrix/federation/v2"
    user = q(f"@carol:{remote.name}")

    # Those that answer 200 to a server in the room.
    def reads(room, event):
        return {
            "make_join": ("GET", f"{v1}/make_join/{q(room)}/{user}?ver=11", None),
            "make_leave": ("GET", f"{v1}/make_leave/{q(room)}/{q(bob)}", None),
            "state": ("GET", f"{v1}/state/{q(room)}?event_id={q(event)}", None),
            "state_ids": ("GET", f"{v1}/state_ids/{q(room)}?event_id={q(event)}", None),
            "backfill": ("GET", f"{v1}/backfill/{q(room)}?v={q(event)}&limit=10", None),
            "event_auth": ("GET", f"{v1}/event_auth/{q(room)}/{q(event)}", None),
            "get_missing_events": ("POST", f"{v1}/get_missing_events/{q(room)}", {"earliest_events": [], "latest_events": [event], "limit": 10, "min_depth": 0}),
            "timestamp_to_event": ("GET", f"{v1}/timestamp_to_event/{q(room)}?ts=0&dir=f", None),
            "hierarchy": ("GET", f"{v1}/hierarchy/{q(room)}?suggested_only=false", None),
            "event": ("GET", f"{v1}/event/{q(event)}", None),
        }

    # Those that take an event; this one is none, so they refuse it whatever the ACL says.
    no_event = {"type": "m.room.member", "content": {}}
    writes = {
        "make_knock": ("GET", f"{v1}/make_knock/{q(room)}/{user}?ver=11", None),
        "send_knock": ("PUT", f"{v1}/send_knock/{q(room)}/{q('$x')}", no_event),
        "invite v1": ("PUT", f"{v1}/invite/{q(room)}/{q('$x')}", no_event),
        "invite v2": ("PUT", f"{v2}/invite/{q(room)}/{q('$x')}", {"room_version": "11", "event": no_event, "invite_room_state": []}),
    }
    for version, base in (("v1", v1), ("v2", v2)):
        for kind in ("send_join", "send_leave"):
            writes[f"{kind} {version}"] = ("PUT", f"{base}/{kind}/{q(room)}/{q('$x')}", no_event)

    def ask(request):
        return remote.fed(hs.fed, *request)

    def by_acl(answer):
        st, r = answer
        return st == 403 and r.get("errcode") == "M_FORBIDDEN" and REFUSED in r.get("error", "")

    def set_acl(deny):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/m.room.server_acl/", {"allow": ["*"], "deny": deny, "allow_ip_literals": True}, a)
        assert st == 200, r

    for name, request in reads(room, event).items():
        st, r = ask(request)
        check(st == 200, f"without an ACL {name} answers ({st}, {r.get('errcode')})")
    for name, request in writes.items():
        st, r = ask(request)
        check(400 <= st < 500 and not by_acl((st, r)), f"without an ACL {name} refuses the event itself ({st}, {r.get('error')})")

    set_acl(["127.0.0.1"])
    for name, request in {**reads(room, event), **writes}.items():
        st, r = ask(request)
        check(by_acl((st, r)), f"a denied server gets 403 from {name} ({st}, {r.get('error', 'an answer')})")
    st, r = ask(("GET", f"{v1}/make_join/{q(other)}/{user}?ver=11", None))
    check(st == 200, f"a room without an ACL still answers it ({st})")
    st, r = ask(("GET", f"{v1}/make_join/{q('!unknown:' + remote.name)}/{user}?ver=11", None))
    check(400 <= st < 500 and not by_acl((st, r)), f"a room this server does not know is not refused by an ACL ({st}, {r.get('error')})")

    set_acl(["example.org"])
    for name, request in reads(room, event).items():
        st, r = ask(request)
        check(st == 200, f"allowed again, {name} answers ({st}, {r.get('errcode')})")


if __name__ == "__main__":
    run_lab(["remote"], scenario)
