#!/usr/bin/env python3
"""Who takes an address of a room away, and what becomes of the room's list of them.

On a throwaway server, with a mock server that has addresses of its own:

  * an address is deleted by who made it, also after they left, by a member with the power to name
    the room, and by an administrator; not by somebody who is not in the room, whatever the power
    levels still say of them, nor by a member without that power;
  * an address that no longer leads anywhere stays in the room's `m.room.canonical_alias` as long as
    nobody takes it out, and keeps nobody from adding, moving or deleting another. Its server is not
    asked for it again;
  * an address that is new there has to lead to the room;
  * when a room is upgraded its addresses lead to the new one, and are still those of who made them.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/roomaddresstest.py [--keep]     (--keep leaves the work directory and database)
"""
import re
from urllib.parse import quote

from fedlab import SERVER_NAME, check, run_lab
from roomadminfedtest import admin

API = "/_matrix/client/v3"
q = lambda text: quote(text, safe="")


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    _, operator = admin(hs)
    asked, leads = [], {}

    def directory(handler, match):
        alias = re.search(r"room_alias=([^&]+)", handler.path)[1].replace("%23", "#").replace("%3A", ":")
        asked.append(alias)
        if alias in leads:
            return handler.answer(200, {"room_id": leads[alias], "servers": [far.name]})
        return handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})

    far.routes.insert(0, (re.compile(r"/_matrix/federation/v1/query/directory"), directory))

    def ok(method, path, body=None, token=a):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def put(name, token, room):
        alias = f"#{name}:{SERVER_NAME}"
        ok("PUT", f"/directory/room/{q(alias)}", {"room_id": room}, token)
        return alias

    def delete(alias, token):
        return hs.req("DELETE", f"{API}/directory/room/{q(alias)}", None, token)[0]

    def leads_to(alias):
        return hs.req("GET", f"{API}/directory/room/{q(alias)}", None, a)[1].get("room_id")

    def name(room, content, token=a):
        st, r = hs.req("PUT", f"{API}/rooms/{q(room)}/state/m.room.canonical_alias/", content, token)
        return st, r.get("errcode")

    def named(room):
        return hs.req("GET", f"{API}/rooms/{q(room)}/state/m.room.canonical_alias/", None, a)[1]

    print("-- who deletes an address")
    room = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
    for token in (b, c):
        ok("POST", f"/join/{q(room)}", {}, token)
    ok("PUT", f"/rooms/{q(room)}/state/m.room.power_levels/", {"users": {alice: 100, bob: 50}})
    alias, second, his = put("first", a, room), put("second", a, room), put("his", b, room)
    check(name(room, {"alias": alias, "alt_aliases": [second, his]}) == (200, None), "the room has three addresses")
    st = delete(alias, c)
    check(st == 403 and leads_to(alias) == room, f"a member without the power does not take one away ({st})")
    for how, path, body, back in (("left", "leave", {}, None), ("was kicked", "kick", {"user_id": bob}, None), ("was banned", "ban", {"user_id": bob}, "unban")):
        ok("POST", f"/rooms/{q(room)}/{path}", body, b if path == "leave" else a)
        st = delete(alias, b)
        check(st == 403 and leads_to(alias) == room, f"a moderator who {how} does not either ({st})")
        if path == "leave":
            check(delete(his, b) == 200 and leads_to(his) is None, "but takes back the one that was his")
        if back:
            ok("POST", f"/rooms/{q(room)}/{back}", body)
        ok("POST", f"/join/{q(room)}", {}, b)
    check(name(room, {"alias": alias, "alt_aliases": [second]}) == (200, None), "without it the room keeps the others")
    st = delete(second, b)
    check(st == 200 and leads_to(second) is None and named(room) == {"alias": alias, "alt_aliases": []},
          f"while he is in the room he may ({st}, {named(room)})")
    st = delete(alias, operator)
    check(st == 200 and leads_to(alias) is None, f"and an administrator may from outside ({st})")

    print("-- an address that leads nowhere any more")
    room = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
    first, theirs = put("one", a, room), f"#theirs:{far.name}"
    leads[theirs] = room
    check(name(room, {"alias": theirs, "alt_aliases": [first]}) == (200, None), "an address of another server is taken when it leads here")
    leads.clear(), asked.clear()
    second = put("two", a, room)
    got = name(room, {"alias": theirs, "alt_aliases": [first, second]})
    check(got == (200, None) and not asked, f"when it is gone, another is still added, and nobody is asked for it ({got}, {asked})")
    got = name(room, {"alias": first, "alt_aliases": [theirs, second]})
    check(got == (200, None), f"and another is the main one ({got})")
    st = delete(second, a)
    check(st == 200 and named(room) == {"alias": first, "alt_aliases": [theirs]}, f"one that is deleted leaves the list ({st}, {named(room)})")
    got = name(room, {"alias": first, "alt_aliases": [theirs, second]})
    check(got == (400, "M_BAD_ALIAS"), f"and does not come back ({got})")
    got = name(room, {"alias": first, "alt_aliases": [theirs, f"#other:{far.name}"]})
    check(got == (400, "M_BAD_ALIAS"), f"nor does a new one that leads nowhere ({got})")
    got = name(room, {"alias": first, "alt_aliases": [theirs, "nonsense"]})
    check(got == (400, "M_INVALID_PARAM"), f"nor one that is none ({got})")
    check(name(room, {"alias": first}) == (200, None), "the one that is gone is taken out")
    got = name(room, {"alias": first, "alt_aliases": [theirs]})
    check(got == (400, "M_BAD_ALIAS"), f"and does not come back either ({got})")

    print("-- an upgrade")
    ok("POST", f"/join/{q(room)}", {}, c)
    hers = put("hers", c, room)
    new = ok("POST", f"/rooms/{q(room)}/upgrade", {"new_version": "11"})["replacement_room"]
    check(leads_to(first) == leads_to(hers) == new and named(new) == {"alias": first},
          f"the addresses lead to the new room, whose main one it is ({named(new)})")
    st = delete(hers, c)
    check(st == 200, f"and who made one still takes it back ({st})")


if __name__ == "__main__":
    run_lab(["far"], run)
