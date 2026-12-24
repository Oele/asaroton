#!/usr/bin/env python3
"""Who the user directory finds: everyone the specification says it must consider.

`POST /user_directory/search` is to know at least the users who share a room with the searcher and
those in a room that anyone may join (join rule `public`) or read (`world_readable` history).
Asaroton took the first 200 rooms of the published list in place of the latter, and left out the
searcher (Sytest: "User directory correctly update on display name change"). The lab: a homeserver
with four users, and a mock server with one more. Zoe searches and shares no room with the others,
unless it says so:

  * members of a public room that is not in the published list are found, also a remote one, and
    they find themselves as others do, but not by a room that is not open;
  * they are gone when the join rule changes, back when the history becomes readable to all, gone
    when that ends, and gone when they leave;
  * a published room that people have to be invited to does not show its members;
  * upper and lower case are the same, also outside ASCII, and `%` and `_` mean themselves;
  * who shares a room with the searcher comes first, then who has a display name; `limited` says
    that there are more;
  * a new display name is found at once, the old one no longer.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/userdirectorytest.py [--keep]     (--keep leaves the work directory and database)
"""
import urllib.parse

from fedlab import check, run_lab

API = "/_matrix/client/v3"
q = lambda s: urllib.parse.quote(s, safe="")


def scenario(hs, peers):
    remote = peers["remote"]
    ann, a = hs.register("ann")
    ben, b = hs.register("ben")
    cas, c = hs.register("cas")
    zoe, z = hs.register("zoe")

    def ok(method, path, body, token):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def name(user, token, new):
        ok("PUT", f"/profile/{q(user)}/displayname", {"displayname": new}, token)

    def search(term, token=z, **more):
        r = ok("POST", "/user_directory/search", {"search_term": term, **more}, token)
        search.limited = r["limited"]
        return [u["user_id"] for u in r["results"]]

    def state(room, kind, content, token=a):
        ok("PUT", f"/rooms/{q(room)}/state/{kind}/", content, token)

    name(ann, a, "Émilie 100%")
    name(ben, b, "Under_score")
    check(search("sender.test") == [], "nobody is in a room: nobody is found")

    print("-- a public room that is not published")
    room = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"}, a)["room_id"]
    check(ok("GET", "/publicRooms", None, z)["chunk"] == [], "it is not in the published list")
    ok("POST", f"/join/{q(room)}", {}, b)
    rob = remote.join(hs.fed, room, "rob")
    check(set(search("sender.test")) == {ann, ben}, f"its members are found ({search('sender.test')})")
    check(search("rob") == [rob], f"the remote one too ({search('rob')})")
    check(search("ann", a) == [ann], f"a member finds herself ({search('ann', a)})")
    check(zoe not in search("zoe"), "someone in no room is still not found")

    print("-- no longer open, and open in another way")
    state(room, "m.room.join_rules", {"join_rule": "invite"})
    check(search("sender.test") == [], "join rule `invite`: they are gone")
    check(search("sender.test", a) == [ben], f"but not for a member, who no longer finds herself ({search('sender.test', a)})")
    state(room, "m.room.history_visibility", {"history_visibility": "world_readable"})
    check(set(search("sender.test")) == {ann, ben}, "readable to all: they are back")
    state(room, "m.room.history_visibility", {"history_visibility": "shared"})
    check(search("sender.test") == [], "no longer: gone")
    ok("PUT", f"/directory/list/room/{q(room)}", {"visibility": "public"}, a)
    check(search("sender.test") == [], "published, but by invitation only: not shown")
    state(room, "m.room.join_rules", {"join_rule": "public"})
    ok("POST", f"/rooms/{q(room)}/leave", {}, b)
    check(search("sender.test") == [ann], f"who leaves is gone ({search('sender.test')})")
    ok("POST", f"/join/{q(room)}", {}, b)

    print("-- the search term")
    for term, want in (("ÉMILIE", [ann]), ("émil", [ann]), ("e\u0301milie", []), ("%", [ann]), ("_", [ben]), ("UNDER", [ben]), ("@BEN:", [ben]), ("nobody", [])):
        check(search(term) == want, f"{term!r} finds {search(term)}")

    print("-- order and limit")
    ok("POST", f"/join/{q(room)}", {}, c)
    shared = ok("POST", "/createRoom", {"preset": "private_chat", "invite": [cas]}, z)["room_id"]
    ok("POST", f"/join/{q(shared)}", {}, c)
    name(cas, c, "")
    found = search("sender.test")
    check(found[0] == cas and set(found[1:]) == {ann, ben} and not search.limited, f"a shared room first ({found}, limited {search.limited})")
    found = search("test", limit=2)
    check(len(found) == 2 and found[0] == cas and search.limited, f"no more than the limit ({found}, limited {search.limited})")
    found = search("test", limit=3)
    check(len(found) == 3 and not search.limited, f"exactly as many as there are ({found}, limited {search.limited})")

    print("-- a new name")
    name(ann, a, "Someone Else")
    check(search("someone") == [ann] and search("émilie") == [], f"{search('someone')}, {search('émilie')}")


if __name__ == "__main__":
    run_lab(["remote"], scenario)
