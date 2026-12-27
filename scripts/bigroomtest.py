#!/usr/bin/env python3
"""What a small answer costs in a room with thousands of members.

A room of a mock server with MEMBERS members (3000 unless given), which Ann joins, and a small room
of her own. The same is done and asked in both, and the answer for the large room may not take much
longer than the one for the small room: nothing reads every member to say something about a few.

- `/messages` with a filter that leaves events out, so that each member event on the page is looked
  up on its own: `prev_content` and `replaces_state` name the membership before it.
- Sliding sync, on `/v4/sync` and the unstable endpoint: an answer with one message, with a new
  display name, and with nothing; the number of members is right.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/bigroomtest.py [--members N] [--keep]     (--keep leaves the work directory and database)
"""
import itertools, json, re, sys, time, urllib.request
from urllib.parse import quote

from fedlab import check, run_lab, signed_event

API, FED = "/_matrix/client/v3", "/_matrix/federation"
V4, UNSTABLE = "/_matrix/client/v4/sync", "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
MEMBERS = int(sys.argv[sys.argv.index("--members") + 1]) if "--members" in sys.argv else 3000


def big_room(hs, far, token, user, members, localpart="hall"):
    """`user` joins a room of the mock server `far` that has this many members. Returns its ID."""
    room, owner = f"!{localpart}:{far.name}", f"@owner:{far.name}"
    depth, now, known = itertools.count(1), int(time.time() * 1000) - 60_000, []

    def event(kind, key, content, auth, sender=owner):
        event_id, made = signed_event(far.name, far.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": sender, "state_key": key, "content": content, "auth_events": auth,
            "prev_events": tip[:], "depth": next(depth), "origin_server_ts": now})
        known.append(made)
        tip[:] = [event_id]
        return event_id

    tip = []
    create = event("m.room.create", "", {"room_version": "11"}, [])
    owned = event("m.room.member", owner, {"membership": "join"}, [create])
    power = event("m.room.power_levels", "", {"users": {owner: 100}}, [create, owned])
    rules = event("m.room.join_rules", "", {"join_rule": "public"}, [create, owned, power])
    auth = [create, power, rules]
    for n in range(members - 1):
        who = f"@member{n}:{far.name}"
        event("m.room.member", who, {"membership": "join", "displayname": f"Member {n}"}, auth, who)

    there = "(?:" + "|".join(re.escape(form) for form in (room, quote(room), quote(room, safe=""))) + ")/"
    far.routes.insert(0, (re.compile(FED + "/v1/make_join/" + there), lambda handler, _match: handler.answer(200, {
        "room_version": "11", "event": {
            "type": "m.room.member", "room_id": room, "sender": user, "state_key": user, "content": {"membership": "join"},
            "auth_events": auth, "prev_events": tip, "depth": next(depth), "origin_server_ts": int(time.time() * 1000)}})))
    far.put_routes.insert(0, (re.compile(FED + "/v2/send_join/" + there), lambda handler, _match, _body: handler.answer(200, {
        "origin": far.name, "members_omitted": False, "state": known, "auth_chain": []})))
    asked = urllib.request.Request(f"{hs.url}{API}/join/{quote(room, safe='')}?server_name={quote(far.name)}", data=b"{}", method="POST",
                                   headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    with urllib.request.urlopen(asked, timeout=600, context=hs.tls_context) as answer:
        assert json.loads(answer.read())["room_id"] == room
    return room


def run(hs, peers):
    ann, a = hs.register("ann")

    def ok(method, path, body=None, token=a):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    small = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
    began = time.time()
    large = big_room(hs, peers["far"], a, ann, MEMBERS)
    here = ok("GET", f"/rooms/{quote(large, safe='')}/joined_members")["joined"]
    check(len(here) == MEMBERS + 1, f"a room with {len(here)} members, joined in {time.time() - began:.0f} s")
    rooms = {"small": f"/rooms/{quote(small, safe='')}", "large": f"/rooms/{quote(large, safe='')}"}

    def quick(what, ask, first=lambda path: None):
        """Asks the same of both rooms in turns; the best of each is what counts. `first` is done
        before that each time, and does not count."""
        took = {name: [] for name in rooms}
        for _ in range(6):
            for name, path in rooms.items():
                first(path)
                began = time.time()
                ask(path)
                took[name].append(time.time() - began)
        best = {name: min(times) for name, times in took.items()}
        check(best["large"] < 2 * best["small"] + 0.05, f"{what}: {best['large'] * 1000:.0f} ms in the large room, {best['small'] * 1000:.0f} ms in the small one")

    # -- sliding sync
    ids, said = {rooms["small"]: small, rooms["large"]: large}, itertools.count(1)
    for endpoint in ("v4", "unstable"):
        at, names = {}, {}

        def sync(path):
            v4, room = endpoint == "v4", ids[path]
            state = {"include": [{"type": "m.room.name"}], "lazy_members": True} if v4 else [["m.room.name", ""], ["m.room.member", "$LAZY"]]
            body = {"conn_id": room, "room_subscriptions": {room: {"timeline_limit": 5, "required_state": state}}, **(at.get(path, {}) if v4 else {})}
            query = "" if v4 or path not in at else f"?timeout=0&pos={quote(at[path]['pos'])}"
            st, r = hs.req("POST", (V4 if v4 else UNSTABLE) + query, body, a)
            assert st == 200, (st, r)
            at[path] = {"pos": r["pos"], "timeout": 0}
            return r["rooms"].get(room, {})

        for path in rooms.values():
            sync(path)
        talk = lambda path: ok("PUT", f"{path}/send/m.room.message/s{next(said)}", {"msgtype": "m.text", "body": "hello"})
        quick(f"{endpoint}: an answer with a message", lambda path: sync(path)["timeline"][-1]["content"]["body"] == "hello" or 1 / 0, talk)
        quick(f"{endpoint}: an answer with nothing new", sync)

        def rename(path):
            names[path] = f"Ann {next(said)}"
            ok("PUT", f"{path}/state/m.room.member/{quote(ann)}", {"membership": "join", "displayname": names[path]})

        def renamed(path):
            (event,) = sync(path)["timeline"]
            assert event["content"]["displayname"] == names[path], (event, names)

        quick(f"{endpoint}: an answer with a new display name", renamed, rename)
        for name, path in rooms.items():
            count = len(ok("GET", f"{path}/joined_members")["joined"])
            talk(path)
            got = sync(path)
            check(got["joined_count"] == count, f"{endpoint}: the {name} room has {got['joined_count']} members")

    # -- /messages with a filter
    for path in rooms.values():
        for n in range(60):
            ok("PUT", f"{path}/state/m.room.member/{quote(ann)}", {"membership": "join", "displayname": f"Ann {n}"})
            ok("PUT", f"{path}/send/m.room.message/m{n}", {"msgtype": "m.text", "body": str(n)})
    only = quote(json.dumps({"types": ["m.room.member"]}))
    page = lambda path: ok("GET", f"{path}/messages?dir=b&limit=50&filter={only}")["chunk"]
    for name, path in rooms.items():
        got = page(path)
        fits = [(e["unsigned"]["prev_content"]["displayname"], e["unsigned"]["replaces_state"]) for e in got[:-1]]
        check(len(got) == 50 and fits == [(e["content"]["displayname"], e["event_id"]) for e in got[1:]],
              f"each membership on a filtered page names the one before it, in the {name} room")
    quick("a filtered page of 50 memberships", page)


if __name__ == "__main__":
    run_lab(["far"], run)
