#!/usr/bin/env python3
"""After joining a room over federation, the history before the join can be paged back to.

A server that joins a room holds the room's state as outliers. When the room's newest event at
the join was a state event (someone else's join, a new name), the join names it as its prev
event, and Asaroton found no gap to backfill from: it lacked nothing the timeline pointed at,
since it held that state event already. The joiner saw none of the history before the join
(tracker #155). The lab: two Asaroton servers. Alice on hs2 creates a public room and writes 30
messages; Carol, also on hs2, joins after them, and Alice renames the room; Bob on hs1 joins
and pages back:

  * he gets all 30 of Alice's messages;
  * and Carol's join and the rename, now part of his history too;
  * a search finds the topic that Alice gave the room at first, which came along with the join,
    once Bob paged back to it, and not before: until then it can not be opened (tracker #767).

The joining server also reports the counts and durations of the join as JSON integers. In a
second room the first candidate is named twice. It is queried once and its delay counts in the total.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/joinhistorytest.py [--keep]     (--keep leaves the work directories and databases)
"""
import json
import re
import time
import urllib.parse

from fedlab import Peer, check, run_pair

q = urllib.parse.quote


def joined_via(hs, room, via):
    joined = [json.loads(line)["fields"] for line in hs.log_lines("joined a room on another server")]
    return [fields for fields in joined if fields.get("room_id") == room and fields.get("via") == via]


def run(hs1, hs2, nonresident):
    alice, a = hs2.register("alice")
    carol, c = hs2.register("carol")
    st, r = hs2.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11", "topic": "kievit at first"}, a)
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
    joined = joined_via(hs1, room, hs2.name)
    metrics = ("state", "auth_chain", "send_join_ms", "check_ms", "store_ms", "total_ms")
    check(len(joined) == 1 and all(type(joined[0].get(key)) is int and joined[0][key] >= 0 for key in metrics),
          f"the JSON join record contains integer counts and millisecond timings ({joined})")
    check(len(joined) == 1 and type(joined[0].get("via_attempts")) is int and joined[0]["via_attempts"] == 1,
          "the direct join succeeds in one attempt")

    def found():
        """What a search for the word of the topic gives, and what opening each of it says."""
        st, r = hs1.req("POST", "/_matrix/client/v3/search", {"search_categories": {"room_events": {"search_term": "kievit"}}}, b)
        assert st == 200, r
        page = r["search_categories"]["room_events"]
        ids = [x["result"]["event_id"] for x in page["results"]]
        return page["count"], [hs1.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/context/{q(event_id)}", None, b)[0] for event_id in ids]

    found_before = found()
    check(found_before == (0, []), f"the topic of before the join, not in his history yet, is not found (count, status of each {found_before})")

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
    found_after = found()
    check(found_after == (1, [200]), f"now that he has the history, a search finds the topic and it opens ({found_after})")

    st, r = hs2.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, a)
    assert st == 200, r
    second_room = r["room_id"]
    delay_ms = 350
    queried = []

    def unknown_room(handler, match):
        queried.append(urllib.parse.unquote(match[1]))
        time.sleep(delay_ms / 1000)
        handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "Unknown room"})

    nonresident.routes.append((re.compile(r"/_matrix/federation/v1/make_join/([^/]+)/"), unknown_room))
    via = urllib.parse.urlencode([("via", nonresident.name), ("via", nonresident.name), ("via", hs2.name)])
    st, r = hs1.req("POST", f"/_matrix/client/v3/join/{q(second_room)}?{via}", {}, b)
    assert st == 200, r
    check(queried == [second_room], f"the repeated via server receives one make_join for this room ({len(queried)} received)")
    retry, = joined_via(hs1, second_room, hs2.name)
    check(type(retry.get("via_attempts")) is int and retry["via_attempts"] == 2,
          f"the first server did not know the room and the join took two attempts ({retry})")
    phases_ms = sum(retry[key] for key in ("send_join_ms", "check_ms", "store_ms"))
    check(retry["total_ms"] >= delay_ms + phases_ms,
          f"the total {retry['total_ms']} ms includes the first server's {delay_ms} ms and the successful phases' {phases_ms} ms")


if __name__ == "__main__":
    nonresident = Peer("nonresident")
    run_pair(lambda hs1, hs2: run(hs1, hs2, nonresident), hs1_config="json = true", hs1_peers=[nonresident])
