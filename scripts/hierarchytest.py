#!/usr/bin/env python3
"""Rooms of other servers in `/hierarchy` and `/room_summary`.

What another server says of a room (federation `/hierarchy`) reaches the client whole:

  * a public room is in the list of a space, also when its history is not for everyone and
    whether or not its server says that the join rule is `public`, which is the default;
  * so is a space that is such a room itself;
  * a room whose join rule is not one that the specification has does not get in the way of the
    rooms next to it.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/hierarchytest.py [--keep]     (--keep leaves the work directory and database)
"""
import re, urllib.parse

from fedlab import check, run_lab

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

    def answer(self, handler, m):
        room_id = urllib.parse.unquote(m.group(1))
        self.asked.append(room_id)
        if room_id not in self.rooms:
            return handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock: no such room"})
        handler.answer(200, {"room": {**self.rooms[room_id], "children_state": self.links(room_id)},
                             "children": [self.rooms[c] for c in self.children[room_id] if c in self.rooms], "inaccessible_children": []})


def scenario(hs, peers):
    far = Far(peers["far"])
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


if __name__ == "__main__":
    run_lab(["far"], scenario)
