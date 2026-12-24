#!/usr/bin/env python3
"""The public room directory, ours and other servers': `server=`, searching and federation.

A client that names another server in `/publicRooms?server=` (Element's Explore does) must get
that server's directory, fetched over federation, and not ours. Asking another server on
somebody's behalf takes a signed-in user, so that the homeserver is no open relay; our own
directory stays open to anyone. A search (`filter.generic_search_term`) looks at every public
room before it cuts a page, and so does a listing of some room types (`filter.room_types`, with
null for rooms without one; tracker #479). Over federation the GET lists the directory and the
POST searches it. Of another server that ignores the types only the rooms that have them get to
the client.

The lab: Alice publishes three rooms and keeps a fourth private; a mock server has a directory
of its own.

The text a search looks at is filled once at startup, in the background, not by the first
search: in a directory of tens of thousands of rooms that took under a minute on a busy disk,
and other searches waited for it (Smaltino's lab, 2026-12-21). After a restart the log says it
was loaded, with the number of public rooms, and a search finds what it found before.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/publicroomstest.py [--keep]
"""
import json, re, time, urllib.error, urllib.parse, urllib.request

from fedlab import SERVER_NAME, check, query, run_lab


def run(hs, peers):
    mock = peers["mock"]
    q = urllib.parse.quote
    alice, token = hs.register("alice")

    def create(body):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"room_version": "11", **body}, token)
        assert st == 200, r
        return r["room_id"]

    garden = create({"preset": "public_chat", "visibility": "public", "name": "Garden club", "room_alias_name": "garden"})
    kitchen = create({"preset": "public_chat", "visibility": "public", "name": "Kitchen", "topic": "Recipes and garden herbs"})
    workshop = create({"preset": "public_chat", "visibility": "public", "name": "Workshop"})
    secret = create({"preset": "private_chat", "name": "Garden secrets"})
    ours = {garden, kitchen, workshop}

    def ids(body):
        return {r["room_id"] for r in body.get("chunk", [])}

    # Our own directory, with and without our own name, and without a token.
    st, r = hs.req("GET", "/_matrix/client/v3/publicRooms", None, token)
    check(st == 200 and ids(r) == ours and r.get("total_room_count_estimate") == 3,
          f"our directory lists the three published rooms, not the private one ({st}, {len(ids(r))})")
    st, first = hs.req("GET", "/_matrix/client/v3/publicRooms?limit=2", None, token)
    check(st == 200 and len(ids(first)) == 2 and first.get("next_batch") == "2",
          "the first directory page returns two rooms and a continuation")
    st, last = hs.req("GET", f"/_matrix/client/v3/publicRooms?limit=2&since={first['next_batch']}", None, token)
    check(st == 200 and len(ids(last)) == 1 and ids(first) | ids(last) == ours
          and last.get("total_room_count_estimate") == 3 and "next_batch" not in last,
          "the last page contains the remaining room and counts all three published rooms")
    st, r = hs.req("GET", f"/_matrix/client/v3/publicRooms?server={q(SERVER_NAME)}", None, token)
    check(st == 200 and ids(r) == ours, f"naming our own server gives the same list ({st})")
    st, r = hs.req("GET", "/_matrix/client/v3/publicRooms")
    check(st == 200 and ids(r) == ours, f"our own directory needs no token ({st})")

    # A search looks at every room before it cuts the page.
    st, p1 = hs.req("POST", "/_matrix/client/v3/publicRooms", {"limit": 1, "filter": {"generic_search_term": "GARDEN"}}, token)
    st2, p2 = hs.req("POST", "/_matrix/client/v3/publicRooms",
                     {"limit": 1, "since": p1.get("next_batch"), "filter": {"generic_search_term": "GARDEN"}}, token)
    found = ids(p1) | ids(p2)
    check(st == 200 and st2 == 200 and len(ids(p1)) == 1 and found == {garden, kitchen} and "next_batch" not in p2,
          f"a search for 'GARDEN' pages through both matches (name and topic, any case), one per page ({st}, {st2}, {len(found)})")
    check(p1.get("total_room_count_estimate") == 2, f"and counts the matches ({p1.get('total_room_count_estimate')})")

    # Terms the database cannot narrow down for us (non-ASCII, quotes) and ones it must take
    # literally (% and _) find exactly the rooms whose text contains them.
    cafe = create({"preset": "public_chat", "visibility": "public", "name": "Café Crème"})
    quoted = create({"preset": "public_chat", "visibility": "public", "name": 'The "Kiln" corner'})
    percent = create({"preset": "public_chat", "visibility": "public", "name": "Glaze 100% matte", "topic": "pot_luck"})
    for term, want in (("CRÈME", {cafe}), ('"kiln"', {quoted}), ("100%", {percent}), ("t_l", {percent}),
                       ("%", {percent}), ("m.room", set()), ("garden", {garden, kitchen})):
        st, r = hs.req("POST", "/_matrix/client/v3/publicRooms", {"limit": 50, "filter": {"generic_search_term": term}}, token)
        check(st == 200 and ids(r) == want, f"a search for {term!r} finds exactly its {len(want)} room(s) ({st}, {len(ids(r))})")
    ours |= {cafe, quoted, percent}

    # Room types: a space, a room of a type of its own, and all the others, which have none.
    kiln = create({"preset": "public_chat", "visibility": "public", "name": "Kiln works", "creation_content": {"type": "m.space"}})
    shelf = create({"preset": "public_chat", "visibility": "public", "name": "Shelf", "creation_content": {"type": "org.example.shelf"}})
    plain = set(ours)
    ours |= {kiln, shelf}

    def listed(limit=50, ask=hs.req, path="/_matrix/client/v3/publicRooms", token=(token,), **filter):
        """The rooms of all pages with this filter, and the count that the first page gives."""
        rooms, count, since = [], None, {}
        while True:
            st, r = ask("POST", path, {"limit": limit, "filter": filter, **since}, *token)
            assert st == 200, r
            rooms += [room["room_id"] for room in r["chunk"]]
            count = r["total_room_count_estimate"] if count is None else count
            if "next_batch" not in r:
                return rooms, count
            since = {"since": r["next_batch"]}

    everything, _ = listed()
    for types, want in ((["m.space"], {kiln}), ([None], plain), ([None, "m.space"], plain | {kiln}),
                        (["org.example.shelf"], {shelf}), (["org.example.other"], set()), ([], ours)):
        rooms, count = listed(room_types=types)
        check(rooms == [r for r in everything if r in want] and count == len(want),
              f"room_types {json.dumps(types)}: exactly those {len(want)} rooms, in the usual order ({len(rooms)}, counted {count})")
    rooms, count = listed(limit=2, room_types=[None])
    check(rooms == [r for r in everything if r in plain] and count == len(plain), f"in pages of two each comes once ({len(rooms)}, counted {count})")
    check(listed(room_types=["m.space"], generic_search_term="kiln") == ([kiln], 1), "with a term, only the space that has it")
    check(listed(room_types=[None], generic_search_term="kiln") == ([quoted], 1), "or only the room that has it")
    afar = {"ask": lambda method, path, body: mock.fed(hs.fed, method, path, body), "path": "/_matrix/federation/v1/publicRooms", "token": ()}
    check(listed(**afar, room_types=["m.space"]) == ([kiln], 1), "another server gets the types that it asks for")
    check(set(listed(**afar, room_types=[None])[0]) == plain, "rooms without one too")
    st, r = hs.req("GET", "/_matrix/client/versions")
    check(r.get("unstable_features", {}).get("org.matrix.msc3827.stable") is True, "/versions says so")

    # Another server asks us over federation: GET lists, POST searches; unsigned is refused.
    st, r = mock.fed(hs.fed, "GET", "/_matrix/federation/v1/publicRooms?limit=10")
    check(st == 200 and ids(r) == ours, f"a signed federation GET lists our directory ({st}, {len(ids(r))})")
    st, r = mock.fed(hs.fed, "POST", "/_matrix/federation/v1/publicRooms", {"limit": 10, "filter": {"generic_search_term": "workshop"}})
    check(st == 200 and ids(r) == {workshop}, f"a signed federation POST applies its search ({st}, {len(ids(r))})")
    try:
        urllib.request.urlopen(hs.fed + "/_matrix/federation/v1/publicRooms", timeout=10)
        st = 200
    except urllib.error.HTTPError as e:
        st = e.code
    check(st == 401, f"an unsigned federation request is refused ({st})")

    # The mock server's own directory, for our clients.
    lounge = {"room_id": f"!lounge:{mock.name}", "name": "Mock lounge", "num_joined_members": 4,
              "world_readable": False, "guest_can_join": False, "join_rule": "public"}
    asked = []

    def directory_get(handler, m):
        asked.append(("GET", handler.path, handler.headers.get("Authorization", ""), None))
        handler.answer(200, {"chunk": [lounge], "total_room_count_estimate": 1})

    def directory_post(handler, m, body):
        asked.append(("POST", handler.path, handler.headers.get("Authorization", ""), body))
        term = body.get("filter", {}).get("generic_search_term", "").lower()
        hits = [lounge] if term in lounge["name"].lower() else []
        handler.answer(200, {"chunk": hits, "total_room_count_estimate": len(hits)})

    mock.routes.append((re.compile(r"/_matrix/federation/v1/publicRooms"), directory_get))
    mock.put_routes.append((re.compile(r"/_matrix/federation/v1/publicRooms"), directory_post))

    st, r = hs.req("GET", f"/_matrix/client/v3/publicRooms?server={q(mock.name)}&limit=5", None, token)
    check(st == 200 and ids(r) == {lounge["room_id"]} and r.get("total_room_count_estimate") == 1,
          f"server= another server gives that server's directory, not ours ({st}, {sorted(ids(r))})")
    check(len(asked) == 1 and asked[0][0] == "GET" and "limit=5" in asked[0][1]
          and asked[0][2].startswith("X-Matrix") and re.search(rf'origin="?{re.escape(SERVER_NAME)}"?(,|$)', asked[0][2]),
          f"fetched with a signed federation GET that passes the limit on ({[a[:2] for a in asked]})")

    st, r = hs.req("POST", f"/_matrix/client/v3/publicRooms?server={q(mock.name)}",
                   {"limit": 5, "filter": {"generic_search_term": "Lounge"}}, token)
    check(st == 200 and ids(r) == {lounge["room_id"]}, f"a search on another server's directory finds its room ({st})")
    check(len(asked) == 2 and asked[1][0] == "POST" and asked[1][3].get("filter", {}).get("generic_search_term") == "Lounge",
          f"as a signed federation POST that carries the search ({asked[-1][0] if asked else None}, {asked[-1][3] if asked else None})")
    st, r = hs.req("POST", f"/_matrix/client/v3/publicRooms?server={q(mock.name)}",
                   {"filter": {"generic_search_term": "nothing like it"}}, token)
    check(st == 200 and ids(r) == set(), f"and nothing when it has no match ({st}, {len(ids(r))})")

    # The mock server answers without a look at the types, as servers did before v1.4.
    st, r = hs.req("POST", f"/_matrix/client/v3/publicRooms?server={q(mock.name)}", {"filter": {"room_types": [None]}}, token)
    check(st == 200 and ids(r) == {lounge["room_id"]} and asked[-1][3].get("filter") == {"room_types": [None]},
          f"another server is asked for the types ({st}, {asked[-1][3]})")
    st, r = hs.req("POST", f"/_matrix/client/v3/publicRooms?server={q(mock.name)}", {"filter": {"room_types": ["m.space"]}}, token)
    check(st == 200 and ids(r) == set(), f"and a room of another type that it sends is left out ({st}, {len(ids(r))})")

    before = len(asked)
    st, r = hs.req("GET", f"/_matrix/client/v3/publicRooms?server={q(mock.name)}")
    check(st == 401 and r.get("errcode") == "M_MISSING_TOKEN" and len(asked) == before,
          f"without a token another server's directory is refused, and that server is not asked ({st}, {r.get('errcode')})")


    # Thousands of public rooms (bare rows: no state, so they match nothing). A search reads
    # their text only; building their directory entries would cost per room, or fail on rooms
    # without state.
    # `has_auth_chain_index` has a default, and MySQL has no such column.
    now = int(time.time() * 1000)
    for start in range(1, 3001, 500):  # in parts: psql takes the statement as one argument
        query("INSERT INTO rooms (room_id, room_version, is_public, created_ts) VALUES "
              + ", ".join(f"('!bulk{n}:sender.test', '11', true, {now + n})" for n in range(start, start + 500)))
    st, r = hs.req("GET", "/_matrix/client/v3/publicRooms?limit=5", None, token)
    check(st == 200 and r.get("total_room_count_estimate") == 3008, f"with 3000 more public rooms the directory counts 3008 ({st}, {r.get('total_room_count_estimate')})")
    took = []
    for _ in range(3):
        t0 = time.monotonic()
        st, r = hs.req("POST", "/_matrix/client/v3/publicRooms", {"limit": 20, "filter": {"generic_search_term": "garden"}}, token)
        took.append(time.monotonic() - t0)
        check(st == 200 and ids(r) == {garden, kitchen} and r.get("total_room_count_estimate") == 2,
              f"a search among 3008 public rooms still finds the two gardens ({st}, {len(ids(r))})")
    check(max(took) < 1.0, f"each within a second ({', '.join(f'{x:.2f}s' for x in took)})")
    t0 = time.monotonic()
    st, r = mock.fed(hs.fed, "POST", "/_matrix/federation/v1/publicRooms", {"limit": 20, "filter": {"generic_search_term": "workshop"}})
    took = time.monotonic() - t0
    check(st == 200 and ids(r) == {workshop} and took < 1.0, f"and so does a search from another server ({st}, {len(ids(r))}, {took:.2f}s)")

    t0 = time.monotonic()
    rooms, count = listed(room_types=["m.space"])
    took = time.monotonic() - t0
    check((rooms, count) == ([kiln], 1) and took < 1.0, f"and so does a listing of the spaces ({len(rooms)}, {took:.2f}s)")

    # The search keeps up with changes between searches: a new name, a redacted topic, a room
    # leaving the directory, a new public room.
    def search(term):
        st, r = hs.req("POST", "/_matrix/client/v3/publicRooms", {"limit": 50, "filter": {"generic_search_term": term}}, token)
        assert st == 200, r
        return ids(r)

    check(search("garden") == {garden, kitchen}, "before the changes: the two gardens")
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(workshop)}/state/m.room.name", {"name": "Garden tools"}, token)
    assert st == 200, r
    check(search("garden") == {garden, kitchen, workshop}, f"a renamed room is found under its new name ({len(search('garden'))})")
    st, state = hs.req("GET", f"/_matrix/client/v3/rooms/{q(kitchen)}/state", None, token)
    topic_id = next(e["event_id"] for e in state if e["type"] == "m.room.topic")
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(kitchen)}/redact/{q(topic_id)}/redact-topic", {}, token)
    assert st == 200, r
    check(search("garden") == {garden, workshop}, "a room whose matching topic was redacted is no longer found")
    st, r = hs.req("PUT", f"/_matrix/client/v3/directory/list/room/{q(garden)}", {"visibility": "private"}, token)
    assert st == 200, r
    check(search("garden") == {workshop}, "a room taken out of the directory is no longer found")
    shed = create({"preset": "public_chat", "visibility": "public", "name": "Garden shed"})
    check(search("garden") == {workshop, shed}, "a new public room is found at once")

    st, r = hs.req("GET", "/_matrix/client/v3/publicRooms?limit=1")
    public = r["total_room_count_estimate"]
    loaded_before = len(hs.log_lines("room directory text loaded"))
    hs.stop()
    hs.start()
    deadline = time.time() + 30
    while time.time() < deadline and len(hs.log_lines("room directory text loaded")) <= loaded_before:
        time.sleep(0.2)
    loaded = hs.log_lines("room directory text loaded")[loaded_before:]
    check(len(loaded) == 1 and f"rooms={public}" in loaded[0],
          f"after a restart the text of the {public} public rooms is loaded before any search ({loaded[-1:]})")
    check(search("garden") == {workshop, shed}, "after the restart a search finds the same rooms")


if __name__ == "__main__":
    run_lab(["mock"], run)
