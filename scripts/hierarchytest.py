#!/usr/bin/env python3
"""Rooms of other servers in `/hierarchy` and `/room_summary`.

What another server says of a room (federation `/hierarchy`) reaches the client whole:

  * a public room is in the list of a space, also when its history is not for everyone and
    whether or not its server says that the join rule is `public`, which is the default;
  * so is a space that is such a room itself;
  * a room whose join rule is not one that the specification has does not get in the way of the
    rooms next to it.

A room that this server is not in is not told about as if it were:

  * somebody who is invited to one, or has knocked, sees what the servers that are in it say, and
    when these are silent what came with the invitation;
  * others see it only if it is open to them, whoever asked first;
  * the same for a room that all users of this server have left. When nobody answers, what is
    left of it here is shown to those who may see it;
  * other servers are not told about either.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/hierarchytest.py [--keep]     (--keep leaves the work directory and database)
"""
import re, time, urllib.parse

from fedlab import SERVER_NAME, check, run_lab, signed_event

API = "/_matrix/client/v1"


def q(text):
    return urllib.parse.quote(text, safe="")


class Far:
    """The rooms that a mock server tells about, and the questions it got for them."""

    def __init__(self, peer):
        self.peer = peer
        self.rooms = {}
        self.children = {}
        self.asked = []
        self.host = f"@host:{peer.name}"
        peer.routes.append((re.compile(r"/_matrix/federation/v1/hierarchy/([^/?]+)"), self.answer))

    def room(self, name, children=(), **extra):
        """A room of this server; `extra` goes into its summary, `None` leaves a field out."""
        room_id = f"!{name}:{self.peer.name}"
        summary = {"room_id": room_id, "name": name, "num_joined_members": 3, "world_readable": False,
                   "guest_can_join": False, "join_rule": "public", **extra}
        self.rooms[room_id] = {k: v for k, v in summary.items() if v is not None}
        self.children[room_id] = list(children)
        return room_id

    def links(self, room_id):
        return [{"type": "m.space.child", "state_key": child, "sender": f"@far:{self.peer.name}", "origin_server_ts": n + 1,
                 "content": {"via": [self.peer.name]}} for n, child in enumerate(self.children[room_id])]

    def forget(self, room_id):
        del self.rooms[room_id]

    def stripped(self, name, rule):
        """The stripped state that goes with an invitation or the answer to a knock."""
        return [{"type": ty, "state_key": key, "sender": self.host, "content": content} for ty, key, content in (
            ("m.room.create", "", {"room_version": "11"}), ("m.room.name", "", {"name": name}),
            ("m.room.join_rules", "", {"join_rule": rule}), ("m.room.member", self.host, {"membership": "join"}))]

    def invite(self, hs, room_id, user, name):
        """Invites a user of the homeserver to a room of this server."""
        now = int(time.time() * 1000)
        event_id, event = signed_event(self.peer.name, self.peer.key, "ed25519:k1", {
            "type": "m.room.member", "state_key": user, "sender": self.host, "room_id": room_id, "content": {"membership": "invite"},
            "origin_server_ts": now, "depth": 5, "auth_events": ["$" + "a" * 43], "prev_events": ["$" + "b" * 43]})
        st, r = self.peer.fed(hs.fed, "PUT", f"/_matrix/federation/v2/invite/{q(room_id)}/{q(event_id)}",
                              {"room_version": "11", "event": event, "invite_room_state": self.stripped(name, "invite")})
        assert st == 200, r

    def take_knocks(self, name):
        """Answers `make_knock` and `send_knock` for any of its rooms."""
        def make(handler, m):
            room_id, user = (urllib.parse.unquote(part) for part in m.groups())
            handler.answer(200, {"room_version": "11", "event": {
                "type": "m.room.member", "state_key": user, "sender": user, "room_id": room_id, "content": {"membership": "knock"},
                "origin_server_ts": int(time.time() * 1000), "depth": 5, "auth_events": ["$" + "a" * 43], "prev_events": ["$" + "b" * 43]}})
        self.peer.routes.append((re.compile(r"/_matrix/federation/v1/make_knock/([^/?]+)/([^/?]+)"), make))
        self.peer.put_routes.append((re.compile(r"/_matrix/federation/v1/send_knock/"),
                                     lambda handler, m, body: handler.answer(200, {"knock_room_state": self.stripped(name, "knock")})))

    def answer(self, handler, m):
        room_id = urllib.parse.unquote(m.group(1))
        self.asked.append(room_id)
        if room_id not in self.rooms:
            return handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock: no such room"})
        handler.answer(200, {"room": {**self.rooms[room_id], "children_state": self.links(room_id)},
                             "children": [self.rooms[c] for c in self.children[room_id] if c in self.rooms], "inaccessible_children": []})


def scenario(hs, peers):
    far, other = Far(peers["far"]), peers["other"]
    _, alice = hs.register("alice")

    def hierarchy(room, token=alice, **query):
        return get(f"{API}/rooms/{q(room)}/hierarchy?{urllib.parse.urlencode(query)}", token)

    def get(path, token=alice):
        try:
            return hs.req("GET", path, None, token)
        except OSError as error:
            return 0, {"error": str(error)}

    def names(answer):
        st, r = answer
        return [room.get("name") for room in r["rooms"]] if st == 200 else (st, r)

    def space(name, children):
        """A space of alice's, with these rooms of the mock server."""
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "name": name, "creation_content": {"type": "m.space"}}, alice)
        assert st == 200, r
        for n, child in enumerate(children):
            st, e = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(r['room_id'])}/state/m.space.child/{q(child)}", {"via": [far.peer.name], "order": f"{n:04}"}, alice)
            assert st == 200, e
        return r["room_id"]

    print("-- what the other server says of the join rule")
    said, unsaid = far.room("said"), far.room("unsaid", join_rule=None)
    odd, odd_open = far.room("odd", join_rule="org.example.x"), far.room("odd-open", join_rule="org.example.x", world_readable=True)
    closed = far.room("closed", join_rule="invite")
    got = hierarchy(space("Ours", [said, unsaid, closed]))
    check(names(got) == ["Ours", "said", "unsaid"], f"a space here lists the public rooms of the other server ({names(got)})")
    check([r.get("join_rule") for r in got[1].get("rooms", [])[1:]] == ["public", "public"], "and says that they are")
    got = hierarchy(far.room("theirs", [said, closed, unsaid], room_type="m.space"))
    check(names(got) == ["theirs", "said", "unsaid"], f"and so does a public space of the other server ({names(got)})")
    st, r = get(f"{API}/room_summary/{q(unsaid)}")
    check(st == 200 and r.get("join_rule") == "public", f"/room_summary has the join rule as well ({st}, {r})")

    print("-- a join rule that is not in the specification")
    got = hierarchy(space("Odd ones", [said, odd, odd_open, unsaid]))
    check(names(got) == ["Odd ones", "said", "odd-open", "unsaid"], f"the rooms next to it are there, and it is itself if everyone may read it ({names(got)})")
    check({r.get("name"): r.get("join_rule") for r in got[1].get("rooms", [])}.get("odd-open") == "org.example.x", "with the rule that it has")
    got = hierarchy(far.room("theirs-odd", [odd, said], room_type="m.space"))
    check(names(got) == ["theirs-odd", "said"], f"in a space of the other server as well ({names(got)})")

    print("-- a room that somebody here is invited to")
    _, bob = hs.register("bob")
    alice_id = f"@alice:{SERVER_NAME}"

    def summary(room, token=alice):
        st, r = get(f"{API}/room_summary/{q(room)}", token)
        return (st, r.get("name"), r.get("join_rule"), r.get("num_joined_members"), r.get("membership"))

    party = far.room("party", join_rule="invite", num_joined_members=7)
    far.invite(hs, party, alice_id, "Party as invited")
    check(summary(party) == (200, "party", "invite", 7, "invite"), f"who is invited sees what the other server says of it ({summary(party)})")
    check(names(hierarchy(party)) == ["party"], f"in /hierarchy as well ({names(hierarchy(party))})")
    check(summary(party, bob)[0] == 404 and hierarchy(party, bob)[0] == 403, f"who is not invited sees nothing ({summary(party, bob)}, {hierarchy(party, bob)[0]})")
    open_house = far.room("open", join_rule="public")
    far.invite(hs, open_house, alice_id, "Open as invited")
    check(summary(open_house, bob)[:3] == (200, "open", "public"), f"but a public room is public for all of us ({summary(open_house, bob)})")
    check(summary(open_house, None)[:3] == (200, "open", "public"), f"also without an account ({summary(open_house, None)})")
    check(summary(party, None)[0] == 404, f"which the closed one is not ({summary(party, None)})")

    far.forget(party)
    check(summary(party) == (200, "Party as invited", "invite", 1, "invite"), f"when that server is silent, the invitation says it ({summary(party)})")
    check(names(hierarchy(party)) == ["Party as invited"], f"in /hierarchy as well ({names(hierarchy(party))})")
    check(summary(party, bob)[0] == 404, "to who is invited only")
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(party)}/leave", {}, alice)
    check(summary(party)[0] == 404, f"and no longer once it is refused ({st}, {summary(party)})")

    far.take_knocks("Club as answered")
    club = far.room("club", join_rule="knock", num_joined_members=9)
    st, r = hs.req("POST", f"/_matrix/client/v3/knock/{q(club)}?via={q(far.peer.name)}", {}, alice)
    check(st == 200 and summary(club) == (200, "club", "knock", 9, "knock"), f"after a knock it is the same ({st}, {summary(club)})")
    far.forget(club)
    check(summary(club) == (200, "Club as answered", "knock", 1, "knock"), f"also when the server is silent ({summary(club)})")

    print("-- a room that we have all left")

    def left(name, preset, renamed, **extra):
        """A room that alice made and left to a user of the mock server, who renamed it."""
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11", "name": name}, alice)
        assert st == 200, r
        room_id = r["room_id"]
        far.peer.join(hs.fed, room_id, "stays")
        if preset == "private":
            st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room_id)}/state/m.room.join_rules/", {"join_rule": "invite"}, alice)
            assert st == 200, r
        st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/leave", {}, alice)
        assert st == 200, r
        far.rooms[room_id] = {**far.rooms[said], "room_id": room_id, "name": renamed, "num_joined_members": 4, **extra}
        far.children[room_id] = []
        return room_id

    was_open, was_closed = left("was open", "public", "renamed"), left("was closed", "private", "still closed", join_rule="invite")
    check(summary(was_open, bob)[:4] == (200, "renamed", "public", 4), f"its name is what those say who are still in it ({summary(was_open, bob)})")
    check(names(hierarchy(was_open, bob)) == ["renamed"], f"in /hierarchy as well ({names(hierarchy(was_open, bob))})")
    check(summary(was_closed, bob)[0] == 404, f"a closed one is closed ({summary(was_closed, bob)})")
    far.rooms[was_open]["join_rule"] = "invite"
    check(summary(was_open, bob)[0] == 404, f"also one that was closed after we left ({summary(was_open, bob)})")
    far.forget(was_open)
    far.forget(was_closed)
    check(summary(was_open, bob)[:3] == (200, "was open", "public"), f"when nobody answers, we say what we knew ({summary(was_open, bob)})")
    check(summary(was_closed, bob)[0] == 404, "to those who may see it")

    print("-- what other servers are told")
    far.invite(hs, party, alice_id, "Party as invited")
    st, ours = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "name": "Ours, open", "creation_content": {"type": "m.space"}}, alice)
    st, inside = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "name": "Inside"}, alice)
    for child in (party, was_open, inside["room_id"]):
        st, e = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(ours['room_id'])}/state/m.space.child/{q(child)}", {"via": [far.peer.name]}, alice)
        assert st == 200, e
    st, r = other.fed(hs.fed, "GET", f"/_matrix/federation/v1/hierarchy/{q(ours['room_id'])}")
    told = ([c["room_id"] for c in r.get("children", [])], r.get("inaccessible_children"))
    check(st == 200 and told == ([inside["room_id"]], []), f"of a space here, the rooms that we are in ourselves ({st}, {told})")
    for name, room_id in (("a room that alice is invited to", party), ("one that we have left", was_open)):
        st, r = other.fed(hs.fed, "GET", f"/_matrix/federation/v1/hierarchy/{q(room_id)}")
        check(st == 404, f"nothing of {name} ({st}, {r.get('room', {}).get('name')})")


if __name__ == "__main__":
    run_lab(["far", "other"], scenario)
