#!/usr/bin/env python3
"""One server in a room cannot end everyone's history.

When a client pages back past what asaroton holds, it asks the room's other servers for older
events. It asked them in the order of their names and stopped at the first that answered with
anything it did not have: a server whose name sorted first could answer with a new event of its
own every time, and the room's history ended there for every user (tracker #150, after Synapse's
GHSA-6qf2). Now the servers with the most members are asked first, and an answer counts only
when it reaches back from where we asked and something of it could be stored.

The lab: two asaroton servers, hs1 and hs2, and a mock server `bad` whose name sorts before
hs2's. Alice on hs2 creates a public room and writes 30 messages; three users of `bad` join, so
that `bad` has the most members; Alice writes one more; Bob on hs1 joins. `bad` answers every /backfill with a fresh
message of its own. Bob pages back:

  * and gets all 31 of Alice's messages;
  * `bad` was asked, and hs2 too.

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/backfillordertest.py [--keep]     (--keep leaves the work directories and databases)
"""
import re, shutil, sys, tempfile, time, urllib.parse

import fedlab
from fedlab import DATABASE, Homeserver, Peer, check, psql, signed_event

q = urllib.parse.quote


def main():
    works = [tempfile.mkdtemp(prefix=f"fedlab-hs{n}-") for n in (1, 2)]
    hs1 = Homeserver(works[0], [], server_name=None, database=f"{DATABASE}_hs1")
    hs2 = Homeserver(works[1], [hs1], server_name=None, database=f"{DATABASE}_hs2")
    # A mock whose name sorts before hs2's, so that the old order asks it first.
    bad = Peer("bad")
    for _ in range(50):
        if bad.name < hs2.name:
            break
        bad = Peer("bad")
    if bad.name > hs2.name:
        # The new order does not depend on it; only the old one would not ask `bad` first.
        print(f"note: no mock port sorts before hs2's ({hs2.name}); the old order would ask hs2 first")
    bad.destination = hs2.name
    hs1.peers = [hs2, bad]
    hs2.peers = [hs1, bad]
    for hs in (hs1, hs2):
        psql(f"CREATE DATABASE {hs.database}")
    try:
        hs1.start()
        hs2.start()
        run(hs1, hs2, bad)
    finally:
        for hs in (hs1, hs2):
            hs.stop()
        if fedlab.KEEP or fedlab.failures:
            print(f"kept: {' '.join(works)} and databases {hs1.database} {hs2.database}")
        else:
            for hs in (hs1, hs2):
                fedlab.drop_database(hs.database)
            for work in works:
                shutil.rmtree(work, ignore_errors=True)
    print("\nFAILED" if fedlab.failures else "\nall passed")
    sys.exit(1 if fedlab.failures else 0)


def run(hs1, hs2, bad):
    alice, a = hs2.register("alice")
    st, r = hs2.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    assert st == 200, r
    room = r["room_id"]
    for n in range(1, 31):
        st, r = hs2.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m{n}", {"msgtype": "m.text", "body": f"alice {n}"}, a)
        assert st == 200, r
    villains = [bad.join(hs2.fed, room, f"v{n}") for n in range(3)]
    # The newest event before Bob's join a message, so that his server holds a gap to fill
    # from (a state event there is held as part of the room's state: see tracker #155).
    st, r = hs2.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m31", {"msgtype": "m.text", "body": "alice 31"}, a)
    assert st == 200, r

    bob, b = hs1.register("bob")
    st, r = hs1.req("POST", f"/_matrix/client/v3/join/{q(room)}?server_name={q(hs2.name)}", {}, b)
    assert st == 200, r

    st, state = hs2.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/state", None, a)
    assert st == 200, state
    by_key = {(e["type"], e["state_key"]): e["event_id"] for e in state}
    asked = []

    def serve_backfill(handler, m):
        """A fresh message of a villain's every time, after the newest event: never history."""
        asked.append(time.time())
        st, r = hs2.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=1", None, a)
        latest = r["chunk"][0]["event_id"]
        _, ev = signed_event(bad.name, bad.key, "ed25519:k1", {
            "type": "m.room.message", "room_id": room, "sender": villains[0],
            "content": {"msgtype": "m.text", "body": f"not history {len(asked)}"},
            "prev_events": [latest], "depth": 1000 + len(asked), "origin_server_ts": int(time.time() * 1000),
            "auth_events": [by_key[("m.room.create", "")], by_key[("m.room.power_levels", "")], by_key[("m.room.member", villains[0])]]})
        handler.answer(200, {"origin": bad.name, "origin_server_ts": int(time.time() * 1000), "pdus": [ev]})

    bad.routes.append((re.compile(r"/_matrix/federation/v1/backfill/([^/?]+)"), serve_backfill))

    seen, token = set(), None
    for _ in range(6):
        st, r = hs1.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=20" + (f"&from={q(token)}" if token else ""), None, b)
        assert st == 200, r
        seen |= {e["content"]["body"] for e in r.get("chunk", []) if e.get("type") == "m.room.message" and e.get("sender") == alice}
        token = r.get("end")
        if not token:
            break
    check(len(seen) == 31, f"Bob gets all 31 of Alice's messages ({len(seen)})")
    check(len(asked) >= 1, f"bad, with the most members, was asked ({len(asked)} times)")


if __name__ == "__main__":
    main()
