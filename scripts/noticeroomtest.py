#!/usr/bin/env python3
"""Server notices go to the room that the notices account made for the user.

Tags are the user's own, so `m.server_notice` on another room, or on none, changes nothing:

- the first notice makes a room and invites the user, and that invitation cannot be declined,
  through `/leave` nor as a state event, whatever is tagged;
- later notices, and the alert about a report to an administrator, come in the same room, also
  when the user took the tag away or put it on a room of their own;
- a user who left is invited again; until they join, the room has the tag;
- the notices account can be an account that somebody uses: an ordinary room of theirs is no room
  for notices, nor is one that somebody else was invited to.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/noticeroomtest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from roomadminfedtest import admin, ok

API = "/_matrix/client/v3"
TAG = "m.server_notice"


def run(hs, peers):
    operator, access = admin(hs)
    notices, account = hs.register("server")
    reader, token = hs.register("reader")
    other, others = hs.register("other")

    def at(room):
        return f"{API}/rooms/{quote(room, safe='')}"

    def invitations(who=token):
        return set(ok(hs, "GET", API + "/sync?timeout=0", token=who).get("rooms", {}).get("invite", {}))

    def notice(body, user=reader):
        return hs.req("POST", "/_synapse/admin/v1/send_server_notice", {"user_id": user, "content": {"msgtype": "m.text", "body": body}}, access)

    def holds(room, event, who=token):
        return hs.req("GET", f"{at(room)}/event/{quote(event, safe='')}", None, who)[0] == 200

    def tags(room, user=reader):
        return f"{API}/user/{quote(user, safe='')}/rooms/{quote(room, safe='')}/tags"

    def has_tag(room):
        return TAG in ok(hs, "GET", tags(room), token=token)["tags"]

    def new_room(who, **more):
        return ok(hs, "POST", API + "/createRoom", {"preset": "private_chat", **more}, who)["room_id"]

    # An ordinary room of the same account, which the reader is in and calls their notices room.
    ordinary = new_room(account, invite=[reader])
    ok(hs, "POST", at(ordinary) + "/join", {}, token)
    ok(hs, "PUT", f"{tags(ordinary)}/{TAG}", {}, token)
    st, first = notice("first")
    rooms = invitations()
    check(st == 200 and len(rooms) == 1 and not holds(ordinary, first.get("event_id", "$none")),
          f"the first notice makes a room of its own ({st}, {len(rooms)} invitations)")
    if len(rooms) != 1:
        return
    room = rooms.pop()
    check(has_tag(room), "which has the tag")

    def decline_all(when):
        st, r = hs.req("POST", at(room) + "/leave", {}, token)
        check((st, r.get("errcode")) == (403, "M_CANNOT_LEAVE_SERVER_NOTICE_ROOM"), f"{when}: /leave does not decline the invitation ({st}, {r.get('errcode')})")
        st, r = hs.req("PUT", f"{at(room)}/state/m.room.member/{quote(reader, safe='')}", {"membership": "leave"}, token)
        check(st == 403 and room in invitations(), f"{when}: nor does a state event ({st})")

    decline_all("tagged")
    ok(hs, "DELETE", f"{tags(room)}/{TAG}", None, token)
    decline_all("without the tag")

    # The tag is gone, as when the server stopped before it was set.
    st, second = notice("second")
    check(st == 200 and invitations() == {room}, f"a notice before they joined is in the same room ({st}, {len(invitations())} invitations)")
    check(has_tag(room), "which has the tag again")
    ok(hs, "POST", at(room) + "/join", {}, token)
    check(holds(room, first["event_id"]) and holds(room, second["event_id"]), "both notices are there")

    ok(hs, "DELETE", f"{tags(room)}/{TAG}", None, token)
    own = new_room(token)
    for where in (own, ordinary):
        ok(hs, "PUT", f"{tags(where)}/{TAG}", {}, token)
    st, third = notice("third")
    check(st == 200 and not invitations() and holds(room, third["event_id"]) and not has_tag(room),
          f"with the tag on other rooms: the same room, and the tags stay as the user wants them ({st}, {third.get('error')})")

    ok(hs, "POST", at(room) + "/leave", {}, token)
    st, fourth = notice("fourth")
    check(st == 200 and invitations() == {room}, f"who left is invited again ({st}, {len(invitations())} invitations)")
    decline_all("invited again")
    ok(hs, "POST", at(room) + "/join", {}, token)
    check(holds(room, fourth.get("event_id", "$none")), "and the notice is there")

    # Somebody else in the room would read along.
    ok(hs, "POST", at(room) + "/invite", {"user_id": other}, account)
    st, fifth = notice("fifth")
    ok(hs, "POST", at(room) + "/join", {}, others)
    fresh = invitations()
    check(st == 200 and len(fresh) == 1 and not holds(room, fifth["event_id"], others), f"not a room that somebody else can read ({st}, {len(fresh)} invitations)")

    st, r = notice("to itself", notices)
    check(st == 400, f"no notice to the account that sends them ({st}, {r.get('errcode')})")

    # The alert about a report to an administrator with the tag on a room of their own.
    mine = new_room(access)
    ok(hs, "PUT", f"{tags(mine, operator)}/{TAG}", {}, access)
    ok(hs, "POST", f"{API}/users/{quote(other, safe='')}/report", {"reason": uuid.uuid4().hex}, token)
    check(wait_for(lambda: invitations(access), 15, 0.25), "the alert about a report makes a notices room for the administrator")


if __name__ == "__main__":
    run_lab(["mock"], run, extra_config="[server_notices]\nenabled = true\n")
