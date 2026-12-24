#!/usr/bin/env python3
"""A kick does not lift a ban, and an unban does not remove a member.

Both end in a `leave` membership, and the server let either stand in for the other: kicking a
banned user lifted the ban, and unbanning a member put them out of the room (tracker #451, found
with Sytest). Only the state someone starts from tells them apart:

  * /kick: 403 for a banned user, who stays banned and cannot join; 403 for someone who was never
    in the room or has left; a member, an invited and a knocking user are put out;
  * /unban: 403 for a member, who stays, and for someone who has left; a banned user may join
    again after it;
  * a `leave` sent as a state event, which names neither, still lifts a ban;
  * without the power to kick or ban, all of it is 403.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/kickbantest.py [--keep]     (--keep leaves the work directory and database)
"""
from urllib.parse import quote

from fedlab import check, run_lab


def scenario(hs, peers):
    api = "/_matrix/client/v3"
    ann, a = hs.register("ann")
    ben, b = hs.register("ben")
    cat, c = hs.register("cat")
    st, r = hs.req("POST", api + "/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    assert st == 200, r
    room = r["room_id"]
    path = f"{api}/rooms/{quote(room, safe='')}"

    def act(what, user, token=a):
        st, r = hs.req("POST", f"{path}/{what}", {"user_id": user}, token)
        return st, r.get("errcode")

    def join(token):
        return hs.req("POST", path + "/join", {}, token)[0]

    def membership(user):
        st, r = hs.req("GET", f"{path}/state/m.room.member/{quote(user, safe='')}", None, a)
        return r.get("membership") if st == 200 else None

    def refused(what, user, stays, who):
        answer = act(what, user)
        check(answer == (403, "M_FORBIDDEN") and membership(user) == stays, f"/{what} on {who} is refused ({answer}, membership {membership(user)})")

    refused("kick", ben, None, "someone who was never in the room")
    refused("unban", ben, None, "someone who was never in the room")
    assert join(b) == 200
    refused("unban", ben, "join", "a member")
    check(act("kick", ben)[0] == 200 and membership(ben) == "leave", "/kick puts a member out")
    refused("kick", ben, "leave", "someone who has left")
    refused("unban", ben, "leave", "someone who has left")

    assert act("ban", ben)[0] == 200
    refused("kick", ben, "ban", "a banned user")
    check(join(b) == 403, "after that kick the banned user still cannot join")
    check(act("invite", ben)[0] == 403, "nor be invited")
    check(act("unban", ben)[0] == 200 and membership(ben) == "leave", "/unban lifts the ban")
    check(join(b) == 200, "and the user can join again")

    assert act("ban", ben)[0] == 200
    st, r = hs.req("PUT", f"{path}/state/m.room.member/{quote(ben, safe='')}", {"membership": "leave"}, a)
    check(st == 200 and membership(ben) == "leave", f"a leave sent as a state event lifts a ban too ({st})")

    assert act("invite", cat)[0] == 200
    check(act("kick", cat)[0] == 200 and membership(cat) == "leave", "/kick withdraws an invite")
    st, r = hs.req("PUT", f"{path}/state/m.room.join_rules/", {"join_rule": "knock"}, a)
    assert st == 200, r
    st, r = hs.req("POST", f"{api}/knock/{quote(room, safe='')}", {}, c)
    assert st == 200, r
    check(act("kick", cat)[0] == 200 and membership(cat) == "leave", "/kick turns a knock down")

    st, r = hs.req("PUT", f"{path}/state/m.room.join_rules/", {"join_rule": "public"}, a)
    assert st == 200, r
    assert join(b) == 200 and join(c) == 200
    for what in ("kick", "ban"):
        check(act(what, cat, b) == (403, "M_FORBIDDEN") and membership(cat) == "join", f"/{what} without the power for it is refused")
    assert act("ban", cat)[0] == 200
    check(act("unban", cat, b) == (403, "M_FORBIDDEN") and membership(cat) == "ban", "and so is /unban")


if __name__ == "__main__":
    run_lab([], scenario)
