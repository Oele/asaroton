#!/usr/bin/env python3
"""`M_INCOMPATIBLE_ROOM_VERSION` goes out with the version it is about.

A server that cannot use a room's version has to be told which version that is: `room_version` is
required with this error in the server-server API, and a client is to look there too. Ours went
out as M_UNSUPPORTED_ROOM_VERSION without it, in both directions (tracker #452, found with Sytest):

  * make_join and make_knock from a server whose `ver` lacks the room's version: 400 with the
    code and the version, and no other server's name in the text;
  * an invite into a room of a version this server does not know: the same;
  * a join and a knock of our own that the other server refuses with it: the client gets its
    code, version and text;
  * creating a room in an unknown version stays M_UNSUPPORTED_ROOM_VERSION.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/roomversionerrortest.py [--keep]     (--keep leaves the work directory and database)
"""
import re
import urllib.parse

from fedlab import check, run_lab

CODE = "M_INCOMPATIBLE_ROOM_VERSION"


def q(text):
    return urllib.parse.quote(text, safe="")


def scenario(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")
    api, v1 = "/_matrix/client/v3", "/_matrix/federation/v1"
    st, r = hs.req("POST", api + "/createRoom", {
        "preset": "public_chat", "room_version": "11",
        "initial_state": [{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]}, a)
    assert st == 200, r
    room, user = r["room_id"], q(f"@bob:{remote.name}")

    for kind in ("make_join", "make_knock"):
        st, r = remote.fed(hs.fed, "GET", f"{v1}/{kind}/{q(room)}/{user}?ver=1&ver=org.example.old")
        check((st, r.get("errcode"), r.get("room_version")) == (400, CODE, "11"), f"{kind} without the room's version ({st}, {r})")
        check(remote.name not in r.get("error", ""), f"its text does not blame the server that asks ({r.get('error')})")
    st, r = remote.fed(hs.fed, "GET", f"{v1}/make_knock/{q(room)}/{user}?ver=11")
    check(st == 200, f"with the room's version make_knock answers ({st})")

    invite = {"room_version": "org.example.new", "event": {"type": "m.room.member"}, "invite_room_state": []}
    st, r = remote.fed(hs.fed, "PUT", f"/_matrix/federation/v2/invite/{q('!new:' + remote.name)}/{q('$x')}", invite)
    check((st, r.get("errcode"), r.get("room_version")) == (400, CODE, "org.example.new"), f"an invite into a room of an unknown version ({st}, {r})")

    refusal = {"errcode": CODE, "error": "please upgrade", "room_version": "org.example.new"}
    remote.routes.append((re.compile(r"/_matrix/federation/v1/make_(join|knock)/"), lambda handler, m: handler.answer(400, refusal)))
    there = "!there:" + remote.name
    for kind in ("join", "knock"):
        st, r = hs.req("POST", f"{api}/{kind}/{q(there)}?via={q(remote.name)}&server_name={q(remote.name)}", {}, a)
        check((st, r.get("errcode"), r.get("room_version")) == (400, CODE, "org.example.new") and "please upgrade" in r.get("error", ""),
              f"a {kind} the other server refuses for the version ({st}, {r})")

    st, r = hs.req("POST", api + "/createRoom", {"room_version": "org.example.new"}, a)
    check((st, r.get("errcode")) == (400, "M_UNSUPPORTED_ROOM_VERSION"), f"creating a room in an unknown version ({st}, {r.get('errcode')})")


if __name__ == "__main__":
    run_lab(["remote"], scenario)
