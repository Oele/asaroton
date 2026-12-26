#!/usr/bin/env python3
"""A new name or picture goes to the rooms that somebody is in, and to no others.

A profile change sends a membership event to every joined room, one after the other. Bob changes
his name while he leaves rooms, is removed from some, and is invited again to others: in each of
those his membership stays what it became. The rooms he stays in show the new name.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/profileleavetest.py [--keep]     (--keep leaves the work directory and database)
"""
import threading

from fedlab import check, run_lab
from redactionordertest import API, q

ROOMS = 45


def scenario(hs, peers):
    alice, a = hs.register("alice")

    def ask(method, path, body=None, token=a):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def leave(room, user, token):
        ask("POST", f"/rooms/{q(room)}/leave", {}, token)

    def kick(room, user, token):
        ask("POST", f"/rooms/{q(room)}/kick", {"user_id": user})

    def kick_and_invite(room, user, token):
        kick(room, user, token)
        ask("POST", f"/rooms/{q(room)}/invite", {"user_id": user})

    # From the last room to the first, and the other way round: the order in which the server
    # goes through the rooms is its own.
    for name, step in (("bob", -1), ("cas", 1)):
        user, token = hs.register(name)
        rooms = [ask("POST", "/createRoom", {"preset": "public_chat"})["room_id"] for _ in range(ROOMS)]
        for room in rooms:
            ask("POST", f"/join/{q(room)}", {}, token)
        change = threading.Thread(target=lambda: ask("PUT", f"/profile/{q(user)}/displayname", {"displayname": "New name"}, token))
        out = {}
        change.start()
        for i, room in enumerate(rooms[::step][:ROOMS * 2 // 3]):
            what, membership = ((leave, "leave"), (kick, "leave"), (kick_and_invite, "invite"))[i % 3]
            what(room, user, token)
            out[room] = membership
        change.join()
        back = []
        for room in rooms:
            member = ask("GET", f"/rooms/{q(room)}/state/m.room.member/{q(user)}")
            if room not in out:
                assert (member["membership"], member.get("displayname")) == ("join", "New name"), member
            elif member["membership"] != out[room]:
                back.append((out[room], member["membership"]))
        check(not back, f"{name} is in none of the {len(out)} rooms that he left or was removed from ({len(back)}: {sorted(set(back))})")


if __name__ == "__main__":
    run_lab([], scenario)
