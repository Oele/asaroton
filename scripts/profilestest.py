#!/usr/bin/env python3
"""Profile updates in sliding sync (the profiles extension, MSC4262, `org.matrix.msc4262.profiles`)
and in classic sync (MSC4429, `org.matrix.msc4429.users`).

A sliding sync connection that asks for it gets, for the people it shares a room with (and the user
themselves): every set field the first time, afterwards only what changed (`updated` with the
new value, `removed` for a cleared field), and `null` for someone who no longer shares a room.
`fields` limits the fields, `lists`/`rooms` the rooms. A waiting request wakes for a change in a
profile it hands out. A status of one's own (MSC4426) is the case smalt shows live.

Classic sync gives every field its filter asks for: the first time, for someone who comes into a
shared room, and once to a session that goes on from a token after a restart, with `null` for a
field that is not set. Element Web asks for each field it was told nothing about, again and again
(tracker #448). A profile of another server's user is asked for once in a few minutes, a failure
too, unless a client wants the whole profile or the name.

Whose profiles a connection gets for certain lists or rooms is found without reading the members
that other servers have there.

The lab: Alice and Bob share a room, Carol shares none with Alice. Ivy and Jon are in a room with
sixty users of another server.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/profilestest.py [--keep]
"""
import json, os, re, threading, time, urllib.parse

os.environ["RUST_LOG"] = "info,sqlx::query=debug"

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
EXT = "org.matrix.msc4262.profiles"
STATUS = "org.matrix.msc4426.status"
CALL = "org.matrix.msc4426.call"


def run(hs, peers):
    q = urllib.parse.quote
    alice, a_token = hs.register("alice")
    bob, b_token = hs.register("bob")
    carol, c_token = hs.register("carol")
    st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11", "name": "Studio"}, a_token)
    assert st == 200, created
    room_id = created["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room_id)}", {}, b_token)
    assert st == 200, r

    def set_status(token, who, text, emoji):
        st, r = hs.req("PUT", f"/_matrix/client/v3/profile/{q(who)}/{STATUS}", {STATUS: {"text": text, "emoji": emoji}}, token)
        assert st == 200, r

    set_status(b_token, bob, "at the kiln", "🔥")
    set_status(c_token, carol, "elsewhere", "🌙")

    def sync(conn, pos=None, ext=None, timeout=0):
        body = {"conn_id": conn, "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 1}},
                "extensions": {EXT: {"enabled": True, **(ext or {})}} if ext is not None else {}}
        path = f"{SLIDING}?timeout={timeout}" + (f"&pos={pos}" if pos else "")
        st, r = hs.req("POST", path, body, a_token)
        assert st == 200, r
        return r["pos"], r.get("extensions", {}).get(EXT, {}).get("users")

    # First answer: every set field of everyone Alice shares a room with, and her own.
    pos, users = sync("all", ext={})
    users = users or {}
    check(set(users) == {alice, bob}, f"the first answer covers Alice and Bob, not Carol ({sorted(users)})")
    check(users.get(bob, {}).get("updated", {}).get(STATUS) == {"text": "at the kiln", "emoji": "🔥"}
          and users.get(bob, {}).get("updated", {}).get("displayname") is not None,
          f"with all of Bob's set fields ({sorted(users.get(bob, {}).get('updated', {}))})")

    # Nothing changed: nothing for profiles.
    pos, users = sync("all", pos, ext={})
    check(users is None, f"an unchanged profile is not sent again ({users})")

    # A change: only that field.
    set_status(b_token, bob, "glazing", "🏺")
    pos, users = sync("all", pos, ext={})
    check(users == {bob: {"updated": {STATUS: {"text": "glazing", "emoji": "🏺"}}, "removed": []}},
          f"a new status comes as Bob's only update ({users})")

    # A waiting request wakes for it.
    got = {}

    def wait():
        t0 = time.monotonic()
        got["result"] = sync("all", pos, ext={}, timeout=10000)
        got["took"] = time.monotonic() - t0

    waiter = threading.Thread(target=wait)
    waiter.start()
    time.sleep(1)
    set_status(b_token, bob, "back at four", "🕓")
    waiter.join(15)
    pos, users = got.get("result", (pos, None))
    check(users and users.get(bob, {}).get("updated", {}).get(STATUS, {}).get("emoji") == "🕓" and got.get("took", 99) < 5,
          f"a waiting request wakes for Bob's new status ({got.get('took', 0):.1f}s)")

    # A cleared field.
    st, r = hs.req("DELETE", f"/_matrix/client/v3/profile/{q(bob)}/{STATUS}", None, b_token)
    assert st == 200, r
    pos, users = sync("all", pos, ext={})
    check(users == {bob: {"updated": {}, "removed": [STATUS]}}, f"a cleared status comes as removed ({users})")

    # Someone who no longer shares a room: null.
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/leave", {}, b_token)
    assert st == 200, r
    pos, users = sync("all", pos, ext={})
    check(users == {bob: None}, f"Bob, gone from the only shared room, comes as null ({users})")

    # Fields and scope.
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room_id)}", {}, b_token)
    assert st == 200, r
    set_status(b_token, bob, "here again", "👋")
    _, users = sync("fields", ext={"fields": [STATUS]})
    check(users == {bob: {"updated": {STATUS: {"text": "here again", "emoji": "👋"}}, "removed": []}},
          f"fields limits the answer to the status (Alice has none) ({users})")
    _, users = sync("scoped", ext={"lists": ["no-such-list"]})
    check(users is None, f"a scope that covers no room hands out no profiles ({users})")
    _, users = sync("plain")
    check(users is None, "a connection without the extension gets nothing of it")

    profile = f"/_matrix/client/v3/profile/{q(bob)}"
    fields = {"displayname": "Bob", "avatar_url": "mxc://example.org/bob"}
    for key, value in fields.items():
        st, r = hs.req("PUT", f"{profile}/{key}", {key: value}, b_token)
        assert st == 200, r
    for key, value in fields.items():
        path = f"{profile}/{key}"
        other = "avatar_url" if key == "displayname" else "displayname"
        st, field = hs.req("GET", path, None, b_token)
        check(st == 200 and field.get(key) == value, f"Bob reads his {key} after setting it")
        for attempt in (1, 2):
            st, r = hs.req("DELETE", path, None, b_token)
            check(st == 200 and r == {}, f"DELETE {key}, attempt {attempt} ({st}, {r})")
            st, current = hs.req("GET", profile, None, b_token)
            check(st == 200 and key not in current and current.get(other) == fields[other],
                  f"only {key} is absent after DELETE attempt {attempt}")
        legacy_path = f"/_matrix/client/r0/profile/{q(bob)}/{key}"
        st, r = hs.req("PUT", legacy_path, {key: value}, b_token)
        assert st == 200, r
        st, field = hs.req("GET", legacy_path, None, b_token)
        check(st == 200 and field.get(key) == value, f"legacy clients can still set and read {key}")

    classic(hs)
    remote(hs, peers["mock"])
    crowded(hs, peers["mock"])


def classic(hs):
    q = urllib.parse.quote
    v3 = "/_matrix/client/v3"
    (dora, d_token), (emil, e_token), (fay, f_token) = (hs.register(n) for n in ("dora", "emil", "fay"))
    st, created = hs.req("POST", f"{v3}/createRoom", {"preset": "public_chat"}, d_token)
    assert st == 200, created
    room = q(created["room_id"])
    st, r = hs.req("POST", f"{v3}/join/{room}", {}, e_token)
    assert st == 200, r
    busy = {"text": "throwing pots", "emoji": "🏺"}

    def put(token, who, field, value):
        st, r = hs.req("PUT", f"{v3}/profile/{q(who)}/{field}", {field: value}, token)
        assert st == 200, r

    put(e_token, emil, STATUS, busy)

    def sync(since=None, fields=(STATUS, CALL), timeout=0):
        # Without presence: after a restart one's own is news, which answers a waiting sync at once.
        asked = {"presence": {"not_types": ["*"]}}
        if fields:
            asked["org.matrix.msc4429.profile_fields"] = {"ids": list(fields)}
        path = f"{v3}/sync?timeout={timeout}&set_presence=offline&filter={q(json.dumps(asked))}" + (f"&since={since}" if since else "")
        t0 = time.monotonic()
        st, r = hs.req("GET", path, None, d_token)
        assert st == 200, r
        users = {who: u["profile_updates"] for who, u in r.get("org.matrix.msc4429.users", {}).items()}
        return r["next_batch"], users, time.monotonic() - t0

    nothing = {STATUS: None, CALL: None}
    first, users, _ = sync()
    check(users == {dora: nothing, emil: {STATUS: busy, CALL: None}},
          f"a first classic sync gives every asked field, null for one that is not set ({users})")
    since, users, _ = sync(first)
    check(users == {}, f"the next one gives nothing for unchanged profiles ({users})")
    _, users, _ = sync(fields=())
    check(users == {}, "a filter without profile fields gets none")

    # A new name is a membership event too, but Emil was there already.
    put(e_token, emil, "displayname", "Emil the potter")
    since, users, _ = sync(since, fields=(STATUS, CALL, "displayname"))
    check(users == {emil: {"displayname": "Emil the potter"}}, f"a new name brings only the name ({users})")

    st, r = hs.req("POST", f"{v3}/join/{room}", {}, f_token)
    assert st == 200, r
    since, users, _ = sync(since)
    check(users == {fay: nothing}, f"someone who comes into the room comes with every asked field ({users})")

    # After a restart the server does not know what this session was told.
    hs.stop()
    hs.start()
    everyone = {dora: nothing, emil: {STATUS: busy, CALL: None}, fay: nothing}
    since, users, took = sync(since, timeout=2000)
    check(users == everyone, f"a session that goes on after a restart is given every asked field once ({users})")
    check(took > 1.5, f"with the answer that was due, not sooner ({took:.1f}s)")
    since, users, took = sync(since, timeout=1500)
    check(users == {} and took > 1, f"and once only: the next request waits as ever ({users}, {took:.1f}s)")


def remote(hs, peer):
    """What a client asks about a user of another server, and how often that server hears of it."""
    _, token = hs.register("gus")
    hana, nobody = f"@hana:{peer.name}", f"@nobody:{peer.name}"
    away = {"text": "away", "emoji": "🌊"}
    asked = []

    def serve(request, found):
        who = urllib.parse.unquote(found[1])
        asked.append(who)
        if who == hana:
            return request.answer(200, {"displayname": "Hana", STATUS: away})
        return request.answer(404, {"errcode": "M_NOT_FOUND", "error": "No such user"})

    peer.routes.append((re.compile(r"/_matrix/federation/v1/query/profile\?(?:.*&)?user_id=([^&]+)"), serve))

    def get(who, field=""):
        return hs.req("GET", f"/_matrix/client/v3/profile/{urllib.parse.quote(who)}{field and '/' + field}", None, token)

    answers = [get(hana, field) for field in (STATUS, CALL, STATUS, CALL)]
    check([st for st, _ in answers] == [200, 404, 200, 404] and answers[2][1] == {STATUS: away},
          f"the status of another server's user is found, a call is not ({answers})")
    check(asked == [hana], f"four questions about custom fields reach their server once ({asked})")
    st, r = get(hana, "displayname")
    st2, r2 = get(hana)
    check((st, r.get("displayname"), st2, r2.get(STATUS)) == (200, "Hana", 200, away) and asked == [hana] * 3,
          f"the name and the whole profile are asked for anew ({asked})")
    answers = [get(nobody, field) for field in (STATUS, CALL, STATUS)]
    check([st for st, _ in answers] == [404] * 3 and asked == [hana] * 3 + [nobody],
          f"a failure is remembered as well ({answers}, {asked})")


def crowded(hs, peer, crowd=60):
    """Whom the extension covers in a room where most members are of another server."""
    (ivy, i_token), (jon, j_token) = (hs.register(n) for n in ("ivy", "jon"))
    st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11", "name": "Hall"}, i_token)
    assert st == 200, created
    room = created["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{urllib.parse.quote(room)}", {}, j_token)
    assert st == 200, r
    for n in range(crowd):
        peer.join(hs.fed, room, f"u{n}")
    for what, scope in (("a list", {"lists": ["all"]}), ("a room", {"rooms": [room]})):
        before = len(hs.log_lines("rows_returned="))
        st, r = hs.req("POST", f"{SLIDING}?timeout=0", {
            "conn_id": what, "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 1}},
            "room_subscriptions": {room: {"timeline_limit": 1}},
            "extensions": {EXT: {"enabled": True, **scope}}}, i_token)
        assert st == 200, r
        users = r.get("extensions", {}).get(EXT, {}).get("users") or {}
        check(set(users) == {ivy, jon}, f"for {what} with {crowd} members of another server: Ivy and Jon ({sorted(users)})")
        rows = [int(re.search(r"rows_returned=(\d+)", line)[1]) for line in hs.log_lines("rows_returned=")[before:] if "room_memberships" in line]
        check(rows and max(rows) < crowd, f"and no statement reads all members (most rows: {max(rows, default=None)})")


if __name__ == "__main__":
    run_lab(["mock"], run)
