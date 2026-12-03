#!/usr/bin/env python3
"""What another server sends as an invite's room state reaches the invitee in a sensible form.

A server that invites a user here sends stripped state with the invite (the room's name,
avatar, create event), which reaches the invitee's /sync as it is. asaroton checked only that it
was a list: an entry of any form or size went to the client (tracker #153, after Synapse's
GHSA-f3r3). On a throwaway server, a mock server invites alice with 120 entries of stripped
state: the create event, a name, an entry without a sender, one whose content is a string, one
of 20 KiB, a second name, and 114 member events of others. Alice's sync shows:

  * the invite, with its create event and the first name;
  * none of the four bad entries;
  * at most 50 entries in all.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/invitestatetest.py [--keep]     (--keep leaves the work directory and database)
"""
import time, urllib.parse

from fedlab import check, run_lab, signed_event, wait_for

q = urllib.parse.quote


def main():
    run_lab(["mock"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')


def run(hs, peers):
    mock = peers["mock"]
    alice, a = hs.register("alice")
    host = f"@host:{mock.name}"
    room = f"!stripped:{mock.name}"
    now = int(time.time() * 1000)
    create_id, create = signed_event(mock.name, mock.key, "ed25519:k1", {
        "type": "m.room.create", "state_key": "", "sender": host, "room_id": room,
        "content": {"room_version": "11"}, "origin_server_ts": now, "depth": 1, "auth_events": [], "prev_events": []})
    invite_id, invite = signed_event(mock.name, mock.key, "ed25519:k1", {
        "type": "m.room.member", "state_key": alice, "sender": host, "room_id": room,
        "content": {"membership": "invite"}, "origin_server_ts": now + 1, "depth": 2,
        "auth_events": [create_id], "prev_events": [create_id]})

    def entry(ty, content, key="", sender=host):
        e = {"type": ty, "state_key": key, "content": content}
        if sender is not None:
            e["sender"] = sender
        return e

    stripped = [
        create,
        entry("m.room.name", {"name": "The right name"}),
        entry("m.room.topic", {"topic": "no sender"}, sender=None),
        entry("m.room.avatar", "a string for content"),
        entry("m.room.topic", {"topic": "x" * 20480}),
        entry("m.room.name", {"name": "A second name"}),
    ] + [entry("m.room.member", {"membership": "join"}, key=f"@m{n}:{mock.name}") for n in range(114)]
    st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v2/invite/{q(room)}/{q(invite_id)}",
                     {"room_version": "11", "event": invite, "invite_room_state": stripped})
    check(st == 200, f"the invitation is taken ({st}, {r.get('errcode')})")

    found = {}

    def invited():
        st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, a)
        found.update(r.get("rooms", {}).get("invite", {}))
        return st == 200 and room in found

    check(wait_for(invited, 5, 0.2), "alice's sync shows the invite")
    events = found.get(room, {}).get("invite_state", {}).get("events", [])
    names = [e["content"].get("name") for e in events if e.get("type") == "m.room.name"]
    check(any(e.get("type") == "m.room.create" for e in events) and names == ["The right name"],
          f"with the create event and the first name only ({names})")
    bad = [e for e in events if "sender" not in e or not isinstance(e.get("content"), dict)
           or len(str(e.get("content"))) > 16384]
    check(not bad, f"none of the bad entries ({[e.get('type') for e in bad]})")
    check(len(events) <= 51, f"at most 50 entries, and alice's own invite ({len(events)})")


if __name__ == "__main__":
    main()
