#!/usr/bin/env python3
"""After joining a room over federation, the history before the join can be paged back to.

A server that joins a room holds the room's state as outliers. When the room's newest event at
the join was a state event (someone else's join, a new name), the join names it as its prev
event, and asaroton found no gap to backfill from: it lacked nothing the timeline pointed at,
since it held that state event already. The joiner saw none of the history before the join
(tracker #155). The lab: two asaroton servers. Alice on hs2 creates a public room and writes 30
messages; Carol, also on hs2, joins after them, and Alice renames the room; Bob on hs1 joins
and pages back:

  * he gets all 30 of Alice's messages;
  * and Carol's join and the rename, now part of his history too.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/joinhistorytest.py [--keep]     (--keep leaves the work directories and databases)
"""
import urllib.parse

from fedlab import check, run_pair

q = urllib.parse.quote


def run(hs1, hs2):
    alice, a = hs2.register("alice")
    carol, c = hs2.register("carol")
    st, r = hs2.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    assert st == 200, r
    room = r["room_id"]
    for n in range(1, 31):
        st, r = hs2.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m{n}", {"msgtype": "m.text", "body": f"alice {n}"}, a)
        assert st == 200, r
    st, r = hs2.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, c)
    assert st == 200, r
    st, r = hs2.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/m.room.name/", {"name": "Renamed after Carol came"}, a)
    assert st == 200, r

    bob, b = hs1.register("bob")
    st, r = hs1.req("POST", f"/_matrix/client/v3/join/{q(room)}?server_name={q(hs2.name)}", {}, b)
    assert st == 200, r

    events, token = [], None
    for _ in range(6):
        st, r = hs1.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=20" + (f"&from={q(token)}" if token else ""), None, b)
        assert st == 200, r
        events += r.get("chunk", [])
        token = r.get("end")
        if not token:
            break
    messages = {e["content"].get("body") for e in events if e.get("type") == "m.room.message" and e.get("sender") == alice}
    check(len(messages) == 30, f"Bob gets all 30 of Alice's messages ({len(messages)})")
    check(any(e.get("type") == "m.room.member" and e.get("state_key") == carol for e in events)
          and any(e.get("type") == "m.room.name" for e in events),
          "and Carol's join and the rename are in his history too")


if __name__ == "__main__":
    run_pair(run)
