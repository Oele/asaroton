#!/usr/bin/env python3
"""What a small answer costs in a room with thousands of members.

A room of a mock server with MEMBERS members (3000 unless given), which Ann joins, and a small room
of her own. The same is done and asked in both, and the answer for the large room may not take much
longer than the one for the small room: nothing reads every member to say something about a few.

- `/messages` with a filter that leaves events out, so that each member event on the page is looked
  up on its own: `prev_content` and `replaces_state` name the membership before it.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/bigroomtest.py [--members N] [--keep]     (--keep leaves the work directory and database)
"""
import itertools, json, re, sys, time, urllib.request
from urllib.parse import quote

from fedlab import check, run_lab, signed_event

API, FED = "/_matrix/client/v3", "/_matrix/federation"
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

    def quick(what, ask):
        """Asks the same of both rooms in turns; the best of each is what counts."""
        took = {name: [] for name in rooms}
        for _ in range(6):
            for name, path in rooms.items():
                began = time.time()
                ask(path)
                took[name].append(time.time() - began)
        best = {name: min(times) for name, times in took.items()}
        check(best["large"] < 2 * best["small"] + 0.05, f"{what}: {best['large'] * 1000:.0f} ms in the large room, {best['small'] * 1000:.0f} ms in the small one")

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
