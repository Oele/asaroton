#!/usr/bin/env python3
"""What a small answer costs in a room with thousands of members.

A room of a mock server with MEMBERS members (3000 unless given), which Ann joins, and a small room
of her own. The same is done and asked in both, and the answer for the large room may not take much
longer than the one for the small room: nothing reads every member to say something about a few.

- `/messages` with a filter that leaves events out, so that each member event on the page has a state
  of its own before it: `prev_content` and `replaces_state` name the membership there. And a page
  with lazily loaded members, which comes with those of its senders.
- One key of the state.
- Sliding sync, on `/v4/sync` and the unstable endpoint: an answer with one message, with a new
  display name, and with nothing; the number of members is right.
- `/v3/sync` with `use_state_after`: an answer with one message, and with a new display name.
- The unread counts of somebody without a receipt: in a room where they took a new name 300 times
  about what they cost in a room where they did not.
- `/timestamp_to_event`, where the large room has 65,536 events more (copied in the database).

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/bigroomtest.py [--members N] [--keep]     (--keep leaves the work directory and database)
"""
import itertools, json, re, sys, time, urllib.request
from urllib.parse import quote

from fedlab import BACKEND, base, changed, check, run_lab, signed_event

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

    def quick(what, ask, first=lambda path: None, among=rooms, times=1, spare=0.05):
        """Asks the same of both rooms in turns, so many times; the best of each is what counts.
        `first` is done before that each time, and does not count. `spare`: how many seconds more than
        twice as long still pass. A busy machine can be too slow six times on end: then it is asked
        again, up to three times in all."""
        took = {name: [] for name in among}
        for _ in range(3):
            for _ in range(6):
                for name, path in among.items():
                    first(path)
                    began = time.time()
                    for _ in range(times):
                        ask(path)
                    took[name].append(time.time() - began)
            (less, least), (more, most) = ((name, min(all_times)) for name, all_times in took.items())
            if most < 2 * least + spare:
                break
        many = f" for {times} times" if times > 1 else ""
        check(most < 2 * least + spare, f"{what}: {most * 1000:.0f} ms in the {more} room, {least * 1000:.0f} ms in the {less} one{many}")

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

    lazy = quote(json.dumps({"lazy_load_members": True}))

    def with_members(path):
        got = ok("GET", f"{path}/messages?dir=b&limit=10&filter={lazy}")
        assert len(got["chunk"]) == 10 and [e["state_key"] for e in got["state"]] == [ann], got

    quick("a page with the members of its senders", with_members, times=5)

    # -- one key of the state
    own = f"state/m.room.member/{quote(ann)}"
    quick("one key of the state", lambda path: ok("GET", f"{path}/{own}")["displayname"] == "Ann 59" or 1 / 0, times=5)

    # -- /v3/sync with use_state_after: the same token can be asked from again
    since, only_here = {}, {path: quote(json.dumps({"room": {"rooms": [ids[path]], "state": {"lazy_load_members": True}}})) for path in ids}

    def since_then(path):
        asked = f"&since={since[path]}" if path in since else ""
        return ok("GET", f"/sync?timeout=0&use_state_after=true&filter={only_here[path]}{asked}")

    def told(path):
        here = since_then(path)["rooms"]["join"][ids[path]]
        return here["timeline"]["events"][-1]["content"], [e["content"] for e in here["state_after"]["events"]]

    def goes_on(write):
        def first(path):
            since[path] = since_then(path)["next_batch"]
            write(path)
        return first

    new_name = lambda path: [{"membership": "join", "displayname": names[path]}]
    quick("use_state_after: an answer with a message", lambda path: told(path)[0]["body"] == "hello" or 1 / 0, goes_on(talk), times=5)
    quick("use_state_after: an answer with a new display name", lambda path: told(path)[1] == new_name(path) or 1 / 0, goes_on(rename), times=5)

    # -- unread counts without a receipt
    bob, b = hs.register("bob")
    both = {}
    for name in ("quiet", "renamed"):
        room = ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
        both[name], ids[both[name]] = f"/rooms/{quote(room, safe='')}", room
        ok("POST", f"/join/{quote(room)}", {}, b)
        ok("PUT", f"{both[name]}/send/m.room.message/unread", {"msgtype": "m.text", "body": "unread"}, b)
    for n in range(300):
        rename(both["renamed"])

    def unread(path):
        body = {"conn_id": f"unread {next(said)}", "room_subscriptions": {ids[path]: {"timeline_limit": 1, "required_state": []}}}
        st, r = hs.req("POST", UNSTABLE, body, a)
        assert st == 200 and r["rooms"][ids[path]]["notification_count"] == 1, (st, r)

    # On a busy machine these 300 names took up to 0.12 s more, and reading the whole state 0.6 s.
    quick("the unread counts after a new name", unread, rename, both, spare=0.2)

    # -- the event of a moment
    for path in rooms.values():
        note = ok("PUT", f"{path}/send/org.example.note/n", {})["event_id"]
    first, events, room = ok("GET", f"{path}/event/{quote(note)}")["origin_server_ts"], base("events"), "room_pk" if BACKEND == "mysql" else "room_id"
    for n in (2 ** k for k in range(16)):
        copied = changed(f"""
            INSERT INTO {events} (stream_ordering, event_id, {room}, event_type, sender, origin_server_ts, depth, json, state_group, received_ts, topo)
            SELECT stream_ordering + {n}, event_id || 'x{n}', {room}, event_type, sender, origin_server_ts + {n * 1000}, depth,
                   REPLACE(json, '' || origin_server_ts, '' || (origin_server_ts + {n * 1000})), state_group, received_ts, topo
              FROM {events} WHERE event_type = 'org.example.note' AND stream_ordering >= (SELECT stream_ordering FROM {events} WHERE event_id = '{note}')""")
        assert copied == n, (copied, n)

    def near(path, ts, direction):
        st, r = hs.req("GET", f"{path.replace('/rooms', '/_matrix/client/v1/rooms')}/timestamp_to_event?ts={ts}&dir={direction}", None, a)
        return r.get("origin_server_ts")

    there, half = rooms["large"], first + 30_000_000
    check((near(there, half - 1, "f"), near(there, half - 1, "b")) == (half, half - 1000), "the event of a moment among 65,536")
    quick("the event of a moment, looking on", lambda path: near(path, first - 1, "f") == first or path != there or 1 / 0)
    quick("the event of a moment, looking back", lambda path: near(path, first + 70_000_000, "b"))


if __name__ == "__main__":
    run_lab(["far"], run)
