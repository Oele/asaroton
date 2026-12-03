#!/usr/bin/env python3
"""Someone who is only invited reads a room's state where its history is visible to them.

/state, /state/{type}/{key} and /members answered anyone with an invitation in full: the
member list and every state event of a private room, before the invitee had joined (tracker
#153). Now an invitee reads them only where the room's history is visible to the invited
(`invited` or `world_readable`), as for its events; the invitation itself, with the room's
name and the like, is in the invitee's sync. On a throwaway server, alice creates a private
room (history `shared`) and invites bob:

  * bob's /state, /state/m.room.name/ and /members are refused;
  * once alice sets the history to `invited`, bob gets /members;
  * once bob has joined, /state, also after alice sets it back to `shared`;
  * in a room alice made with history `joined`, carol, invited and never joined, is refused
    too, while bob, joined, reads it.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/invitedreadtest.py [--keep]     (--keep leaves the work directory and database)
"""
import urllib.parse

from fedlab import check, run_lab

q = urllib.parse.quote


def main():
    run_lab(["mock"], run, federation_extra="disabled = true\n")


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "name": "Secret plans", "invite": [bob]}, a)
    assert st == 200, r
    room = r["room_id"]

    def reads(token, r=room):
        return [hs.req("GET", f"/_matrix/client/v3/rooms/{q(r)}{path}", None, token)[0]
                for path in ("/state", "/state/m.room.name/", "/members")]

    def visibility(value, r=room):
        st, resp = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(r)}/state/m.room.history_visibility/", {"history_visibility": value}, a)
        assert st == 200, resp

    got = reads(b)
    check(got == [403, 403, 403], f"bob, invited, cannot read the state or members ({got})")
    visibility("invited")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/members", None, b)
    check(st == 200 and len(r.get("chunk", [])) == 2, f"with history `invited` he gets /members ({st}, {len(r.get('chunk', []))})")
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, b)
    assert st == 200, r
    visibility("shared")
    got = reads(b)
    check(got == [200, 200, 200], f"joined, he reads them, history `shared` again ({got})")

    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "name": "Joined only", "invite": [bob, carol],
                   "initial_state": [{"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}]}, a)
    assert st == 200, r
    second = r["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(second)}", {}, b)
    assert st == 200, r
    got_carol, got_bob = reads(c, second), reads(b, second)
    check(got_carol == [403, 403, 403] and got_bob == [200, 200, 200],
          f"history `joined`: carol, invited, refused ({got_carol}); bob, joined, reads ({got_bob})")


if __name__ == "__main__":
    main()
