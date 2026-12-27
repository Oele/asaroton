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
  * a new display name is found at once, the old one no longer, also of a remote user;
  * two equal searches give the same people in the same order;
  * a room that a message makes readable to all, where branches of its history come together, shows
    its members;
  * a room that an administrator deletes and an account that is deactivated are gone at once;
  * after any changes, one or several, it finds who is to be found, and after a restart the same;
  * while a large room closes and opens again and again, others do not wait for it, and find who
    shares a room with them, also one that closed a moment ago. Its members are found in the end.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/userdirectorytest.py [--keep]     (--keep leaves the work directory and database)
"""
import random, statistics, threading, time, urllib.parse

from fedlab import BACKEND, base, changed, check, query, run_lab, signed_event, wait_for
from redactionordertest import Room
from roomadminfedtest import admin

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

    def search_once(term, token=z, **more):
        began = time.monotonic()
        r = ok("POST", "/user_directory/search", {"search_term": term, **more}, token)
        search_once.took = time.monotonic() - began
        search.limited = r["limited"]
        return [u["user_id"] for u in r["results"]]

    def search(term, token=z, **more):
        # The server lets a search wait a tenth of a second at most for the last changes. On a busy
        # machine one can go on without them: only what comes sooner has them for sure.
        for _ in range(20):
            found = search_once(term, token, **more)
            if search_once.took < 0.1:
                break
        return found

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
    _, _, ev = remote.make_membership_event(hs.fed, room, "rob", "join")
    ev["content"] = {"membership": "join", "displayname": "Robbie of ELSEWHERE"}
    event_id, ev = signed_event(remote.name, remote.key, "ed25519:k1", ev)
    st, r = remote.fed(hs.fed, "PUT", "/_matrix/federation/v1/send/name", {
        "origin": remote.name, "origin_server_ts": ev["origin_server_ts"], "pdus": [ev]})
    assert st == 200 and r["pdus"] == {event_id: {}}, (st, r)
    check(search("elsewhere") == [rob], f"a remote user's too ({search('elsewhere')})")

    print("-- the same again")
    first = [search("test", limit=n) for n in (1, 2, 3, 50)]
    check(all([search("test", limit=n) for n in (1, 2, 3, 50)] == first for _ in range(3)), f"equal searches, equal answers ({first})")
    check(first[3][:2] == first[1], "a smaller limit gives the first of them")

    print("-- a message that changes the state")
    # Mod makes the room readable to all and leaves. Here the leave comes first, so that the other
    # does not count, until May writes after it: then the state of the two branches is resolved.
    joined = Room(hs, "11", a)
    mod, may = joined.join(remote, "mod"), joined.join(remote, "may")
    levels = ok("GET", f"/rooms/{q(joined.id)}/state/m.room.power_levels", None, a)
    levels["users"][mod] = levels["events"]["m.room.history_visibility"] = 50
    state(joined.id, "m.room.power_levels", levels)
    state(joined.id, "m.room.join_rules", {"join_rule": "invite"})
    readable = joined.event(remote, mod, "m.room.history_visibility", {"history_visibility": "world_readable"}, state_key="")
    leave = joined.event(remote, mod, "m.room.member", {"membership": "leave"}, state_key=mod)
    assert joined.push(remote, leave) == {}
    joined.push(remote, readable)
    shown = lambda: joined.state()["m.room.history_visibility", ""] == readable
    check(not shown() and search("@may") == [], f"by invitation, and not readable to all: not shown ({search('@may')})")
    joined.push(remote, joined.message(remote, may, [readable], "after it"))
    check(shown() and search("@may") == [may], f"readable since a message came: shown ({search('@may')})")
    check(search("@mod") == [], f"but who left is not ({search('@mod')})")

    print("-- rooms and accounts that go")
    operator, root = admin(hs)
    dan, d = hs.register("dan")
    second = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"}, d)["room_id"]
    remote.join(hs.fed, second, "sue")
    check(set(search("@sue")) == {f"@sue:{remote.name}"} and search("@dan") == [dan], "a second open room")
    st, _ = hs.req("DELETE", "/_synapse/admin/v1/rooms/" + q(second), {"purge": True}, root)
    assert st == 200, st
    check(search("@sue") + search("@dan") == [], f"deleted: its members are gone ({search('@sue')}, {search('@dan')})")
    third = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"}, a)["room_id"]
    ok("POST", f"/join/{q(third)}", {}, d)
    name(dan, d, "Daniel")
    check(search("daniel") == [dan], "a third one")
    st, _ = hs.req("POST", "/_synapse/admin/v1/deactivate/" + q(dan), {"erase": True}, root)
    assert st == 200, st
    check(search("daniel") + search("@dan") == [], f"a deactivated account is gone ({search('daniel')}, {search('@dan')})")

    print("-- many changes, one or several between two searches")
    rng = random.Random(580)
    owner, o = hs.register("keeper")
    people = {user: token for user, token in (hs.register(f"many{n}") for n in range(8))}
    names = {user: f"many{n}" for n, user in enumerate(people)}
    rooms = {ok("POST", "/createRoom", {"preset": "public_chat"}, o)["room_id"]: set() for _ in range(5)}
    is_open = {room: True for room in rooms}
    wrong = []
    for turn in range(120):
        for _ in range(rng.choice((1, 1, 2, 9))):
            room, (user, token) = rng.choice(list(rooms)), rng.choice(list(people.items()))
            what = rng.random()
            if what < 0.15:
                is_open[room] = not is_open[room]
                state(room, "m.room.join_rules", {"join_rule": "public" if is_open[room] else "invite"}, o)
            elif what < 0.3:
                names[user] = f"many{rng.randrange(100)}"
                name(user, token, names[user])
            elif user in rooms[room]:
                rooms[room].remove(user)
                ok("POST", f"/rooms/{q(room)}/leave", {}, token)
            elif is_open[room]:
                rooms[room].add(user)
                ok("POST", f"/join/{q(room)}", {}, token)
        shown = {user for room in rooms if is_open[room] for user in rooms[room]}
        digit = str(rng.randrange(10))
        for term, want in (("@many", shown), (digit, {u for u in shown if digit in u[:u.index(":")] + names[u]})):
            found = [u for u in search(term, limit=100) if u in people]
            if set(found) != want or len(found) != len(want):
                wrong.append((turn, term, sorted(want), sorted(found)))
    check(not wrong, f"{turn + 1} times what was to be found ({len(wrong)} times not: {wrong[:2]})")

    print("-- after a restart")
    name(ben, b, "Changed before the stop")
    before = search("test", limit=50)
    hs.stop()
    hs.start()
    found = search("test", limit=50)
    check(found == before, f"the same people ({found}, before {before})")
    check(search("before the") == [ben], f"with the names of now ({search('before the')})")

    print("-- a large room that closes and opens again and again")
    small, large = (ok("POST", "/createRoom", {"preset": "public_chat"}, o)["room_id"] for _ in range(2))
    (kim, k), (lee, l) = hs.register("kim"), hs.register("lee")
    for token in (k, l):
        ok("POST", f"/join/{q(small)}", {}, token)
    # The members come from another server. They are written to the table, twice as many each time:
    # half of it on SQLite, where each event in the room has one of four connections read them all.
    crowd, table = f"@crowd:{remote.name}", base("room_memberships")
    off, key, event, step = ("SET foreign_key_checks = 0; ", "room_pk", "event_pk", 10**6) if BACKEND == "mysql" else ("", "room_id", "event_id", None)
    number = query(f"SELECT {event} FROM {table} WHERE user_id = '{owner}' ORDER BY stream_ordering DESC LIMIT 1")[0][0]
    for n in range(17 if BACKEND == "sqlite" else 18):
        user, source = (f"REPLACE(user_id, '@crowd', '@crowd{n}.')", "user_id LIKE '@crowd%'") if n else (f"'{crowd}'", f"{event} = '{number}'")
        changed(f"{off}INSERT INTO {table} ({key}, user_id, membership, {event}, sender, display_name, stream_ordering) SELECT {key}, {user},"
                f" membership, {f'{event} + {step * 2**n}' if step else event}, sender, 'One of many', stream_ordering FROM {table} WHERE {source}")
    done, rounds, failed = threading.Event(), [], []

    def close_and_open():
        try:
            while not done.is_set():
                for rule in ("invite", "public"):
                    state(large, "m.room.join_rules", {"join_rule": rule}, o)
                    ok("POST", "/user_directory/search", {"search_term": "nobody"}, o)
                rounds.append(time.monotonic())
                done.wait(2)
        except Exception as error:  # reported below
            failed.append(error)

    loop = threading.Thread(target=close_and_open)
    loop.start()
    longest, wrong = [], []
    while len(longest) < 8 and not failed:
        now, took = len(rounds), []
        while len(rounds) == now and not failed:
            for rule in ("invite", "public"):
                state(small, "m.room.join_rules", {"join_rule": rule}, o)
                for who, term, token, want in (("zoe", "before the", z, [ben]), ("kim", "@lee", k, [lee])):
                    found = search_once(term, token)
                    took.append(search_once.took)
                    if found != want:
                        wrong.append((now, rule, who, found))
        longest.append(max(took))
    done.set()
    loop.join()
    check(not failed, f"it goes on all the while ({failed})")
    check(not wrong, f"the others find who they look for ({len(wrong)} times not: {wrong[:3]})")
    usual = statistics.median(longest)
    check(usual < 1, f"and do not wait for it (the longest search of a round {usual * 1000:.0f} ms, of all {max(longest) * 1000:.0f} ms)")
    began = time.monotonic()
    there = wait_for(lambda: search(crowd) == [crowd], 60)
    check(there, f"in the end its members are found ({time.monotonic() - began:.1f} s after the last change)")


if __name__ == "__main__":
    run_lab(["remote"], scenario)
