#!/usr/bin/env python3
"""The user directory after a room was left and joined again over federation (tracker #580).

An open room of a mock server. Ann is the only one of the homeserver in it. Dave leaves it, and then
she does. She joins again, and the state that comes with it is what the room has now: Dave's leave
does not count there, so his first join does, which the homeserver has had all along; Ole left and
Eve came, which it was not told. Zoe, who shares no room with anybody, then finds who is in the room
and nobody else. The first time nobody searches while Ann is away, the second time somebody does.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/userdirectoryjointest.py [--keep]     (--keep leaves the work directory and database)
"""
import itertools, re, time, uuid
from urllib.parse import quote

from fedlab import check, run_lab, signed_event

API, FED = "/_matrix/client/v3", "/_matrix/federation"


def run(hs, peers):
    far = peers["far"]
    ann, a = hs.register("ann")
    _, z = hs.register("zoe")
    room = f"!hall:{far.name}"
    owner, dave, ole, eve = (f"@{name}:{far.name}" for name in ("owner", "dave", "ole", "eve"))
    depth = itertools.count(1)
    known = {}
    tip = []

    def event(kind, key, content, auth, sender=None):
        at = next(depth)
        event_id, known_event = signed_event(far.name, far.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": sender or owner, "state_key": key, "content": content, "auth_events": auth,
            "prev_events": tip[:], "depth": at, "origin_server_ts": int(time.time() * 1000)})
        known[event_id] = known_event
        tip[:] = [event_id]
        return event_id

    create = event("m.room.create", "", {"room_version": "11"}, [])
    owned = event("m.room.member", owner, {"membership": "join"}, [create])
    power = event("m.room.power_levels", "", {"users": {owner: 100}}, [create, owned])
    rules = event("m.room.join_rules", "", {"join_rule": "public"}, [create, owned, power])
    auth = [create, power, rules]

    def comes(user):
        return event("m.room.member", user, {"membership": "join", "displayname": user[1:4].title()}, auth, user)

    def leaves(user, came):
        return event("m.room.member", user, {"membership": "leave"}, [create, power, came], user)

    came = comes(dave)
    ole_came = comes(ole)
    state = [create, owned, power, rules, came, ole_came]

    def make_join(handler, _match):
        handler.answer(200, {"room_version": "11", "event": {
            "type": "m.room.member", "room_id": room, "sender": ann, "state_key": ann, "content": {"membership": "join"},
            "auth_events": auth, "prev_events": tip, "depth": next(depth), "origin_server_ts": int(time.time() * 1000)}})

    def send_join(handler, _match, _body):
        handler.answer(200, {"origin": far.name, "members_omitted": False, "state": [known[e] for e in state], "auth_chain": [known[ole_came]]})

    far.routes.append((re.compile(FED + "/v1/make_join/"), make_join))
    far.put_routes.append((re.compile(FED + "/v2/send_join/"), send_join))

    def ok(method, path, body, token):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def join():
        ok("POST", f"/join/{quote(room)}?server_name={quote(far.name)}", {}, a)

    def search(term=""):
        # One that takes a tenth of a second can be without the last changes (scripts/userdirectorytest.py).
        for _ in range(20):
            began = time.monotonic()
            found = {user["user_id"] for user in ok("POST", "/user_directory/search", {"search_term": term, "limit": 50}, z)["results"]}
            if time.monotonic() - began < 0.1:
                break
        return found

    join()
    check(search() == {ann, owner, dave, ole}, f"Ann is in the room: Zoe finds its members ({search()})")
    state[-1:] = [leaves(ole, ole_came), comes(eve)]
    there = {ann, owner, dave, ole}
    for between in (False, True):
        tip[:] = [e["event_id"] for e in ok("GET", f"/rooms/{quote(room)}/state", None, a) if e["state_key"] == ann]
        left = leaves(dave, came)
        st, r = far.fed(hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}", {
            "origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [known[left]], "edus": []})
        assert st == 200 and r["pdus"] == {left: {}}, (st, r)
        check(search() == there - {dave}, f"Dave left ({search()})")
        ok("POST", f"/rooms/{quote(room)}/leave", {}, a)
        if between:
            check(search() == set(), f"so did Ann, and the room is not known here any more ({search()})")
        join()
        there = {ann, owner, dave, eve}
        found = search()
        check(found == there, f"she is back{', after a search' if between else ''}: Zoe finds who is there now"
              f" (not found {sorted(there - found)}, too many {sorted(found - there)})")
        check(search("dav") == {dave} and search("ole") == set(), f"also by name ({search('dav')}, {search('ole')})")


if __name__ == "__main__":
    run_lab(["far"], run)
