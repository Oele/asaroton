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

The joining server also reports the counts and durations of the join as JSON integers.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/joinhistorytest.py [--keep]     (--keep leaves the work directories and databases)
"""
import json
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
    joined = [json.loads(line)["fields"] for line in hs1.log_lines("joined a room on another server")]
    joined = [fields for fields in joined if fields.get("room_id") == room and fields.get("via") == hs2.name]
    metrics = ("state", "auth_chain", "send_join_ms", "check_ms", "store_ms", "total_ms")
    check(len(joined) == 1 and all(type(joined[0].get(key)) is int and joined[0][key] >= 0 for key in metrics),
          f"the JSON join record contains integer counts and millisecond timings ({joined})")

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
    run_pair(run, hs1_config="json = true")  # fedlab appends this option in [logging].
