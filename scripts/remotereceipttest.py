#!/usr/bin/env python3
"""Read receipts from another server count only for its members, and for events of the room.

A read receipt from another server was stored for any user of that server and any room,
whether the user was in the room or not, and for any event ID: a server could make its users
show up as having read the messages of rooms they are not in (tracker #147, after Synapse's
GHSA-7565). On a throwaway server, with alice in a public room A that bob of a mock server
joins, and in a private room B without him:

  * bob's receipt for alice's message in A reaches alice's sync;
  * one of eve's (same server, not in A) does not;
  * nor one of bob's in B, where he is not;
  * nor one of bob's in A for the message of B.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/remotereceipttest.py [--keep]     (--keep leaves the work directory and database)
"""
import time, urllib.parse

from fedlab import check, run_lab, wait_for

q = urllib.parse.quote


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")

    def create(preset):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": preset, "room_version": "11"}, a)
        assert st == 200, r
        return r["room_id"]

    def message(room, body):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{time.time_ns()}", {"msgtype": "m.text", "body": body}, a)
        assert st == 200, r
        return r["event_id"]

    room_a, room_b = create("public_chat"), create("private_chat")
    bob = remote.join(hs.fed, room_a, "bob")
    eve = f"@eve:{remote.name}"
    in_a, in_b = message(room_a, "in A"), message(room_b, "in B")

    def receipt(room, user, event_id, thread=None):
        data = {"ts": int(time.time() * 1000), **({"thread_id": thread} if thread else {})}
        edu = {"edu_type": "m.receipt", "content": {room: {"m.read": {user: {"event_ids": [event_id], "data": data}}}}}
        txn = {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [], "edus": [edu]}
        st, r = remote.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}", txn)
        assert st == 200, (st, r)

    def readers():
        """(room, user, event) of every read receipt alice's sync shows."""
        st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, a)
        assert st == 200, r
        out = set()
        for room, joined in r.get("rooms", {}).get("join", {}).items():
            for ev in joined.get("ephemeral", {}).get("events", []):
                if ev.get("type") != "m.receipt":
                    continue
                for event_id, kinds in ev.get("content", {}).items():
                    for user in kinds.get("m.read", {}):
                        out.add((room, user, event_id))
        return out

    receipt(room_a, eve, in_a)
    receipt(room_b, bob, in_b)
    # In a thread slot of its own: the unthreaded one is taken by the receipt after it.
    receipt(room_a, bob, in_b, thread="main")
    receipt(room_a, bob, in_a)
    check(wait_for(lambda: (room_a, bob, in_a) in readers(), 5, 0.2), "bob's receipt for alice's message in A reaches alice's sync")
    seen = readers()
    check((room_a, eve, in_a) not in seen, "one of eve's, who is not in A, does not")
    check((room_b, bob, in_b) not in seen, "nor one of bob's in B, where he is not")
    check((room_a, bob, in_b) not in seen and (room_b, bob, in_a) not in seen, "nor one of bob's in A for the message of B")


if __name__ == "__main__":
    main()
