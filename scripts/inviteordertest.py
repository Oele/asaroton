#!/usr/bin/env python3
"""An invitation outlives the ban and the unban that it overtook.

An invitation goes straight to the invited user's server; a ban or an unban goes through the
sender's queue. When someone is unbanned and invited again at once, the invitation can be first.
This server is not in the room and has only the invitation to go by. It took the unban, which is
older, for the end of the invitation, and the user never saw it (tracker #472).

A mock server invites Ada to its room and then delivers the ban and the unban from before. The
invitation has to stay in her classic and sliding sync. A leave that names the invitation ends it.
So does one that names a newer invitation that never arrived.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/inviteordertest.py [--keep]     (--keep leaves the work directory and database)
"""
import time, uuid
from urllib.parse import quote

from fedlab import check, run_lab, signed_event

API = "/_matrix/client/v3"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def scenario(hs, peers):
    mock = peers["mock"]
    ada, token = hs.register("ada")
    host, now = f"@host:{mock.name}", int(time.time() * 1000)

    def member(room, membership, depth, auth, previous):
        return signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": "m.room.member", "state_key": ada, "sender": host, "room_id": room, "content": {"membership": membership},
            "origin_server_ts": now + depth, "depth": depth, "auth_events": auth, "prev_events": [previous]})

    def invite(room, create, event_id, event):
        st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v2/invite/{quote(room, safe='')}/{quote(event_id, safe='')}",
                         {"room_version": "11", "event": event, "invite_room_state": [create]})
        assert st == 200, (st, r)

    def push(*events):
        st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                         {"origin": mock.name, "origin_server_ts": int(time.time() * 1000), "pdus": list(events), "edus": []})
        assert st == 200, (st, r)

    def invited(room):
        st, r = hs.req("GET", f"{API}/sync", None, token)
        assert st == 200, r
        classic = room in r["rooms"].get("invite", {})
        st, r = hs.req("POST", SLIDING, {"lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 1, "required_state": []}}}, token)
        assert st == 200, r
        sliding = "invite_state" in r["rooms"].get(room, {})
        assert classic == sliding, (classic, sliding)
        return classic

    def new_room():
        room = f"!{uuid.uuid4().hex}:{mock.name}"
        create_id, create = signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": "m.room.create", "state_key": "", "sender": host, "room_id": room, "content": {"room_version": "11"},
            "origin_server_ts": now, "depth": 1, "auth_events": [], "prev_events": []})
        ban_id, ban = member(room, "ban", 5, [create_id], create_id)
        unban_id, unban = member(room, "leave", 6, [create_id, ban_id], ban_id)
        invite_id, invitation = member(room, "invite", 7, [create_id, unban_id], unban_id)
        invite(room, create, invite_id, invitation)
        assert invited(room)
        return room, create_id, ban, unban, invite_id

    room, create_id, ban, unban, invite_id = new_room()
    push(unban)
    check(invited(room), "an unban from before the invitation leaves it")
    push(ban)
    check(invited(room), "and so does the ban before that")
    push(member(room, "leave", 8, [create_id, invite_id], invite_id)[1])
    check(not invited(room), "a leave that names the invitation ends it")

    room, create_id, ban, unban, invite_id = new_room()
    push(ban, unban)
    check(invited(room), "both in one transaction leave the invitation")
    newer_id, _ = member(room, "invite", 9, [create_id, invite_id], invite_id)
    push(member(room, "ban", 10, [create_id, newer_id], newer_id)[1])
    check(not invited(room), "a ban that names a newer invitation, which never came, ends this one")


if __name__ == "__main__":
    run_lab(["mock"], scenario)
