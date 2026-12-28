#!/usr/bin/env python3
"""`POST /createRoom` under pressure: several rooms at once, and a sync that is watching.

Rooms asked for at the same moment each come into being. Since room version 12 a room's ID
is the hash of its create event, and two create events of one user with the same content and
the same millisecond are one and the same event. The server has to tell them apart.

A room that is being created shows over sync only once all of it is written. `createRoom`
writes a room as a row of events: the create event, the creator's membership, power levels,
what the preset says, `initial_state`, name and topic. A sync of the same user that is
answered between two of them would show a room without, say, its `m.room.encryption` event.
A client built on matrix-rust-sdk then takes the room for unencrypted until a later answer
says otherwise, and a message sent in between leaves the client in plain text. Here one
device creates encrypted rooms as fast as it can, one after the other and four at a time,
while another device of the same user long-polls. For every room, the first answer that
mentions it has to hold the whole room. Both sync flavours.

A sync from scratch at such a moment waits for the room, two seconds at most, and shows all that an
earlier one had shown: what happened in other rooms after the new one was begun is in it as well.

A room exists whole or not at all. A `createRoom` that fails halfway takes away what it
wrote, and one whose client hangs up halfway goes on to the end. An invitation among its
`initial_state` is one like those in `invite`, and an address there has to be that of the room.

From room version 12 on a tombstone takes a higher level than other state events, also when
`power_level_content_override` gives other levels without naming one for it. One that it names stays.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/createroomtest.py [--keep]
"""
import json, socket, threading, time, urllib.parse
from concurrent.futures import ThreadPoolExecutor

from fedlab import SERVER_NAME, check, query, run_lab, wait_for

AT_ONCE = 8
ROUNDS = 5
ROOMS = 25
# How many seconds a sync from scratch waits for a room that is being created.
WAITS = 2
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
# What createRoom writes for an encrypted room with a name and a topic, apart from the
# creator's membership.
WHOLE = {"m.room.create", "m.room.power_levels", "m.room.join_rules", "m.room.history_visibility", "m.room.guest_access",
         "m.room.encryption", "m.room.name", "m.room.topic"}
ENCRYPTION = {"type": "m.room.encryption", "state_key": "", "content": {"algorithm": "m.megolm.v1.aes-sha2"}}


def create(hs, token, body):
    return hs.req("POST", "/_matrix/client/v3/createRoom", body, token)


def login(hs, user):
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": user}, "password": "pwpwpwpw"})
    assert st == 200, r
    return r["access_token"]


def encrypted(n, **extra):
    return {"preset": "private_chat", "name": f"Room {n}", "topic": "Whole or not at all", "initial_state": [ENCRYPTION], **extra}


def member(user, membership):
    return {"type": "m.room.member", "state_key": user, "content": {"membership": membership}}


def address(alias):
    return {"type": "m.room.canonical_alias", "state_key": "", "content": {"alias": alias}}


def simultaneous_rooms(hs):
    print("-- rooms asked for at the same moment")
    for version in ("12", "11"):
        _, token = hs.register(f"twins{version}")
        answers = []
        with ThreadPoolExecutor(AT_ONCE) as pool:
            for _ in range(ROUNDS):
                answers += list(pool.map(lambda _: create(hs, token, {"preset": "private_chat", "room_version": version}), range(AT_ONCE)))
        refused = [(st, r.get("errcode")) for st, r in answers if st != 200]
        rooms = {r["room_id"] for st, r in answers if st == 200}
        check(not refused, f"room version {version}: all {len(answers)} requests are answered with a room ({len(refused)} were not: {sorted(set(refused))})")
        check(len(rooms) == len(answers) - len(refused), f"room version {version}: and each with a room of its own ({len(rooms)} different rooms)")
        st, joined = hs.req("GET", "/_matrix/client/v3/joined_rooms", None, token)
        check(st == 200 and set(joined.get("joined_rooms", [])) == rooms, f"room version {version}: the creator is in exactly those rooms ({len(joined.get('joined_rooms', []))})")


def first_sync(hs):
    def timed_create(token, n):
        started = time.monotonic()
        st, r = create(hs, token, encrypted(n))
        assert st == 200, r
        return r["room_id"], time.monotonic() - started

    def watch_sliding(token, seen, stop):
        body = {"conn_id": "watch", "lists": {"all": {"ranges": [[0, 199]], "timeline_limit": 1, "required_state": [[t, ""] for t in sorted(WHOLE)]}}}
        pos = None
        while not stop.is_set():
            st, r = hs.req("POST", f"{SLIDING}?timeout=2000" + (f"&pos={pos}" if pos else ""), body, token)
            assert st == 200, r
            pos = r["pos"]
            for room_id, room in r.get("rooms", {}).items():
                seen.setdefault(room_id, {e["type"] for e in room.get("required_state", [])})

    def watch_classic(token, seen, stop):
        since = None
        while not stop.is_set():
            st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=2000" + (f"&since={since}" if since else ""), None, token)
            assert st == 200, r
            since = r["next_batch"]
            for room_id, room in r.get("rooms", {}).get("join", {}).items():
                events = room.get("state", {}).get("events", []) + room.get("timeline", {}).get("events", [])
                seen.setdefault(room_id, {e["type"] for e in events})

    runs = (("sliding sync", watch_sliding, 1), ("classic sync", watch_classic, 1),
            ("sliding sync, four rooms at a time", watch_sliding, 4), ("classic sync, four rooms at a time", watch_classic, 4))
    for number, (label, watch, at_a_time) in enumerate(runs):
        print(f"-- a room is whole when sync first shows it: {label}")
        user, creator = hs.register(f"creator{number}")
        watcher = login(hs, user)
        seen, stop = {}, threading.Event()
        with ThreadPoolExecutor(at_a_time + 1) as pool:
            observer = pool.submit(watch, watcher, seen, stop)
            try:
                time.sleep(0.5)
                results = list(pool.map(lambda n: timed_create(creator, n), range(ROOMS)))
                made = {room_id for room_id, _ in results}
                slowest = max(took for _, took in results)
                arrived = wait_for(lambda: observer.done() or made <= seen.keys(), 15, 0.1)
            finally:
                stop.set()
            observer.result()
        observed = len(made & seen.keys())
        check(arrived and observed == ROOMS,
              f"the other device learns of all {ROOMS} distinct rooms ({observed})")
        partial = {room_id: sorted(WHOLE - seen[room_id]) for room_id in made if room_id in seen and not WHOLE <= seen[room_id]}
        missing = sorted({t for types in partial.values() for t in types})
        check(not partial, f"every room is whole in the first answer that mentions it ({len(partial)} of {ROOMS} were not; missing: {missing})")
        check(slowest < 5, f"creating a room stays quick while a sync is waiting (slowest {slowest:.2f} s)")
        # Nothing got lost on the way: a sync from scratch knows the same rooms.
        if watch is watch_classic:
            st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, watcher)
            assert st == 200, r
            joined = r.get("rooms", {}).get("join", {})
            check(made <= joined.keys(), f"a fresh sync of that device has all {len(made)} rooms ({len(made & joined.keys())})")


def busy_sync(hs):
    print("-- other rooms while a room is being created (classic sync)")
    user, creator = hs.register("busy")
    watcher = login(hs, user)
    st, r = create(hs, creator, {"preset": "private_chat", "name": "Old room"})
    assert st == 200, r
    old_room = r["room_id"]
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, watcher)
    assert st == 200, r
    since, created, stop = r["next_batch"], [], threading.Event()
    _, host_token = hs.register("host")
    invited_to, invitations = [], {}
    # A timeline long enough for everything that waits behind a room in the making.
    wide = urllib.parse.quote(json.dumps({"room": {"timeline": {"limit": 1000}}}))

    def chatter():
        n = 0
        while not stop.is_set():
            hs.message(creator, old_room, f"message {n}")
            n += 1
        return n

    def creating():
        while not stop.is_set():
            st, r = create(hs, creator, encrypted(len(created)))
            assert st == 200, (st, r)
            created.append(r["room_id"])

    def inviting():
        # Someone else invites the user into rooms of theirs, all the while.
        while not stop.is_set():
            st, r = create(hs, host_token, {"preset": "private_chat", "invite": [user]})
            assert st == 200, (st, r)
            invited_to.append(r["room_id"])

    bodies = []

    def read_on():
        nonlocal since
        st, r = hs.req("GET", f"/_matrix/client/v3/sync?timeout=300&since={since}&filter={wide}", None, watcher)
        assert st == 200, r
        since = r["next_batch"]
        for room_id in r.get("rooms", {}).get("invite", {}):
            invitations[room_id] = invitations.get(room_id, 0) + 1
        old = r.get("rooms", {}).get("join", {}).get(old_room, {}).get("timeline", {})
        assert not old.get("limited"), "the test's timeline is too short for what waited"
        bodies.extend(e["content"]["body"] for e in old.get("events", []) if e["type"] == "m.room.message")

    with ThreadPoolExecutor(3) as pool:
        try:
            messages = pool.submit(chatter)
            rooms = pool.submit(creating)
            invites = pool.submit(inviting)
            # On a busy machine allow up to 30 s to make enough rooms.
            ends = time.monotonic() + 4
            while time.monotonic() < ends or (len(created) <= 5 and time.monotonic() < ends + 26):
                read_on()
                if messages.done() or rooms.done() or invites.done():
                    break
        finally:
            stop.set()
        sent = messages.result()
        rooms.result()
        invites.result()
    for _ in range(4):
        read_on()
    distinct = len(set(created))
    check(distinct == len(created) and distinct > 5,
          f"distinct rooms were being created all the while ({distinct} of {len(created)})")
    twice = sorted(n for n in invitations.values() if n != 1)
    check(len(invited_to) > 5 and len(invitations) == len(invited_to) and set(invitations) == set(invited_to) and not twice,
          f"every invitation that arrived meanwhile is reported, and once ({len(invitations)} of {len(invited_to)}; reported more than once: {len(twice)})")
    check(sent > 5 and bodies == [f"message {n}" for n in range(sent)], f"the messages of another room arrive once and in order meanwhile ({len(bodies)} of {sent}, {len(set(bodies))} different)")


def from_scratch(hs):
    print("-- a sync from scratch while a room is being created (classic sync)")
    user, creator = hs.register("scratch")
    st, r = create(hs, creator, {"preset": "private_chat", "name": "Old room"})
    assert st == 200, r
    old_room = r["room_id"]
    # Enough events that a sync falls within the creation of the room.
    large = [ENCRYPTION, *({"type": "org.example.state", "state_key": str(n), "content": {"n": n}} for n in range(60))]
    during, in_time, lacking, partial = 0, 0, [], []
    with ThreadPoolExecutor(1) as pool:
        for n in range(15):
            making = pool.submit(create, hs, creator, encrypted(n, initial_state=large))
            time.sleep(0.02)
            hs.message(creator, old_room, f"message {n}")
            under_way = not making.done()
            began = time.monotonic()
            st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, creator)
            assert st == 200, r
            joined = r["rooms"]["join"]
            # On a busy machine the room can take longer than the sync waits.
            if time.monotonic() - began < WAITS:
                in_time += under_way
                if f"message {n}" not in {e["content"].get("body") for e in joined[old_room]["timeline"]["events"]}:
                    lacking.append(n)
            st, made = making.result()
            assert st == 200, made
            during += under_way
            new = joined.get(made["room_id"])
            if new is not None:
                there = {e["type"] for e in new.get("state", {}).get("events", []) + new["timeline"]["events"]}
                if not WHOLE <= there:
                    partial.append(n)
    check(in_time > 5, f"rooms were being created at the time ({during} of 15), and written before the wait ran out ({in_time})")
    check(not lacking, f"the message that was sent just before is in every such answer (not in {lacking})")
    check(not partial, f"and a new room that is in the answer is whole (not in {partial})")


def failed_creation(hs):
    print("-- a createRoom that fails halfway")
    user, creator = hs.register("failing")
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, creator)
    assert st == 200, r
    since = r["next_batch"]
    # In room version 11 the creator's power comes from the power levels. Without any, the
    # power levels event itself is still allowed, and the join rules after it are not.
    st, r = create(hs, creator, encrypted(0, room_version="11", power_level_content_override={"users": {}}))
    check(st != 200, f"a room whose creator gives away all power is turned down ({st} {r.get('errcode')})")
    # The create event, the membership and the power levels had been written by then.
    st, r = hs.req("GET", f"/_matrix/client/v3/sync?timeout=0&since={since}", None, creator)
    left_behind = r.get("rooms", {}).get("join", {})
    st2, joined = hs.req("GET", "/_matrix/client/v3/joined_rooms", None, creator)
    check(st == 200 and not left_behind and joined.get("joined_rooms") == [],
          f"and nothing of it is left: not over sync, not among the creator's rooms ({len(left_behind)}, {joined.get('joined_rooms')})")
    st, r = create(hs, creator, encrypted(1, invite=[user.replace("failing", "creator0")]))
    check(st == 200, f"the same user can create a room afterwards ({st})")
    invited = hs.req("GET", f"/_matrix/client/v3/rooms/{urllib.parse.quote(r['room_id'])}/members?membership=invite", None, creator)[1]
    check(len(invited.get("chunk", [])) == 1, "and its invitation went out")

    print("-- a room that fails halfway and would have had somebody else in it")
    # Invitations go out when the room is whole, also one among the `initial_state`.
    _, creator = hs.register("careless")
    guest_id, guest = hs.register("guest")
    banned_id, banned = hs.register("banned")
    # Room version 11 again: the creator bans somebody, then gives away all power, and the topic
    # after that is not theirs to set any more.
    st, r = create(hs, creator, {"preset": "private_chat", "room_version": "11", "initial_state": [
        member(guest_id, "invite"), member(banned_id, "ban"),
        {"type": "m.room.power_levels", "state_key": "", "content": {"users": {}}},
        {"type": "m.room.topic", "state_key": "", "content": {"topic": "too late"}}]})
    check(st != 200, f"a room that fails after a ban is turned down ({st} {r.get('errcode')})")
    left = [hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, token)[1].get("rooms", {}) for token in (guest, banned)]
    st, joined = hs.req("GET", "/_matrix/client/v3/joined_rooms", None, creator)
    check(not any(any(rooms.values()) for rooms in left) and joined.get("joined_rooms") == [],
          f"nobody was invited to it, and nothing of it is left ({left}, {joined.get('joined_rooms')})")

    print("-- invitations and addresses among the initial state")
    st, r = create(hs, creator, {"preset": "private_chat", "initial_state": [member(guest_id, "invite"), member(banned_id, "ban")]})
    room = r.get("room_id")
    invited = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, guest)[1].get("rooms", {}).get("invite", {})
    members = hs.req("GET", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room or '')}/members", None, creator)[1].get("chunk", [])
    members = {e["state_key"]: e["content"]["membership"] for e in members}
    check(st == 200 and list(invited) == [room] and members.get(guest_id) == "invite" and members.get(banned_id) == "ban",
          f"who is invited there is invited, and who is banned is banned ({st}, {members})")
    taken, own = f"#taken:{SERVER_NAME}", f"#own:{SERVER_NAME}"
    st, r = hs.req("PUT", f"/_matrix/client/v3/directory/room/{urllib.parse.quote(taken)}", {"room_id": room}, creator)
    assert st == 200, r
    for what, state, expected in (
            ("somebody who does not exist", member(f"@nobody:{SERVER_NAME}", "invite"), 404),
            ("what is no user", member("guest", "invite"), 400),
            ("an address that leads to another room", address(taken), 400),
            ("an address that leads nowhere", address("#nowhere:elsewhere.test"), 400),
            ("no address in the right form", {"type": "m.room.canonical_alias", "content": {"alt_aliases": [1]}}, 400)):
        before = hs.req("GET", "/_matrix/client/v3/joined_rooms", None, creator)[1]["joined_rooms"]
        st, r = create(hs, creator, {"preset": "private_chat", "initial_state": [state]})
        after = hs.req("GET", "/_matrix/client/v3/joined_rooms", None, creator)[1]["joined_rooms"]
        check(st == expected and after == before, f"no room is made with {what} ({st} {r.get('errcode')})")
    for state in ({"type": "m.room.canonical_alias", "content": {"alias": None, "alt_aliases": []}}, address(own)):
        st, r = create(hs, creator, {"preset": "public_chat", "room_alias_name": "own", "initial_state": [state]})
        check(st == 200, f"with its own address, or with none, there is a room ({st} {r.get('errcode')})")
        hs.req("DELETE", f"/_matrix/client/v3/directory/room/{urllib.parse.quote(own)}", None, creator)
    many = [{"type": "org.example.state", "state_key": str(n), "content": {}} for n in range(501)]
    started = time.monotonic()
    st, r = create(hs, creator, {"preset": "private_chat", "initial_state": many[:500]})
    took = time.monotonic() - started
    check(st == 200, f"five hundred events are taken ({st} {r.get('errcode')}, {took:.1f} s)")
    st, r = create(hs, creator, {"preset": "private_chat", "initial_state": many})
    check(st == 400, f"more are too many ({st} {r.get('errcode')})")

    print("-- a create event among the initial state")
    _, creator = hs.register("twice")
    st, r = create(hs, creator, {"preset": "private_chat", "initial_state": [{"type": "m.room.create", "state_key": "", "content": {}}]})
    st2, joined = hs.req("GET", "/_matrix/client/v3/joined_rooms", None, creator)
    stray = query("SELECT count(*) FROM events e WHERE e.event_type = 'm.room.create' AND NOT EXISTS (SELECT 1 FROM rooms r WHERE r.room_id = e.room_id)")
    check(st == 400 and joined.get("joined_rooms") == [] and stray == [["0"]],
          f"is refused before anything is written ({st} {r.get('errcode')}; rooms {joined.get('joined_rooms')}; create events without a room: {stray})")


def tombstone_level(hs):
    print("-- what a tombstone takes")
    _, creator = hs.register("closer")
    for version, override, level in (
            ("12", None, 150), ("12", {"events": {}}, 150), ("12", {"events": {"m.room.topic": 0}}, 150), ("12", {"state_default": 200}, 201),
            ("12", {"state_default": 160, "events": {}}, 161), ("12", {"events": {"m.room.tombstone": 50}}, 50), ("12", {"events": {"m.room.tombstone": 60}}, 60),
            ("11", None, 100), ("11", {"events": {}}, None)):
        st, r = create(hs, creator, {"room_version": version, "preset": "public_chat", **({"power_level_content_override": override} if override else {})})
        assert st == 200, r
        st, levels = hs.req("GET", f"/_matrix/client/v3/rooms/{urllib.parse.quote(r['room_id'])}/state/m.room.power_levels/", None, creator)
        check(levels["events"].get("m.room.tombstone") == level, f"version {version} with {override}: {levels['events'].get('m.room.tombstone')}")
    st, r = create(hs, creator, {"room_version": "12", "power_level_content_override": {"events": None}})
    check(st == 400, f"what are no levels is refused ({st}, {r.get('errcode')})")


def interrupted_creation(hs):
    print("-- a client that hangs up halfway")
    user, creator = hs.register("impatient")
    host, port = hs.url.removeprefix("http://").split(":")
    for n in range(12):
        body = json.dumps(encrypted(n)).encode()
        request = (f"POST /_matrix/client/v3/createRoom HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {creator}\r\n"
                   f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n").encode() + body
        with socket.create_connection((host, int(port))) as s_:
            s_.sendall(request)
            # Long enough for the request to be taken up, too short for the room to be done.
            time.sleep(0.004 * (n % 6) + 0.02 * (n // 6))

    def rooms_now():
        return hs.req("GET", "/_matrix/client/v3/joined_rooms", None, creator)[1].get("joined_rooms", [])

    # Until nothing is being created any more: no new room for a while, and the state of
    # the rooms there are does not grow.
    def picture():
        return sorted((room_id, len(hs.req("GET", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room_id)}/state", None, creator)[1])) for room_id in rooms_now())

    last, since, give_up = None, time.monotonic(), time.monotonic() + 30
    while time.monotonic() - since < 1.5 and time.monotonic() < give_up:
        now = picture()
        if now != last:
            last, since = now, time.monotonic()
        time.sleep(0.2)
    rooms = rooms_now()
    partial = {}
    for room_id in rooms:
        st, state = hs.req("GET", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room_id)}/state", None, creator)
        missing = WHOLE - {e["type"] for e in state}
        if missing:
            partial[room_id] = sorted(missing)
    check(len(rooms) >= 1, f"rooms come into being although nobody waited for the answer ({len(rooms)} of 12)")
    check(not partial, f"and every one of them is whole ({len(partial)} are not: {sorted({t for m in partial.values() for t in m})})")


def run(hs, peers):
    simultaneous_rooms(hs)
    first_sync(hs)
    busy_sync(hs)
    from_scratch(hs)
    failed_creation(hs)
    tombstone_level(hs)
    interrupted_creation(hs)


if __name__ == "__main__":
    run_lab(["mock"], run)
