#!/usr/bin/env python3
"""Sliding sync gives a `prev_batch` with every timeline that has events (tracker #131).

It used to give one only when a room was new to the connection, limited, or widened. A client
that had emptied its cache of a room (the Rust SDK does so for every room when the ignore list
changes) then got the next message without a token to page back from, took it for the start of
the room, and never loaded what came before. Synapse, and Asaroton's own `/v3/sync`, give it
in every answer.

Ada writes three messages, syncs and writes one more. The next answer must carry a
`prev_batch` even though the timeline is not limited. Paging backwards from there must
return the same three earlier messages in reverse order, even across a page boundary.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/ssprevbatchtest.py [--keep]
"""
import urllib.parse

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def run(hs, peers):
    q = urllib.parse.quote
    ada, a = hs.register("ada")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"name": "Pages"}, a)
    assert st == 200, r
    room = r["room_id"]

    def say(n, word):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/t{n}", {"msgtype": "m.text", "body": word}, a)
        assert st == 200, r
        return r["event_id"], ada, word

    def sync(pos=None):
        body = {"conn_id": "pages", "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 10, "required_state": []}}}
        st, r = hs.req("POST", f"{SLIDING}?timeout=0" + (f"&pos={pos}" if pos else ""), body, a)
        assert st == 200, r
        return r["pos"], r.get("rooms", {}).get(room, {})

    def messages(events):
        return [(e.get("event_id"), e.get("sender"), e["content"].get("body"))
                for e in events if e.get("type") == "m.room.message"]

    def page(start, limit):
        query = urllib.parse.urlencode({"dir": "b", "limit": limit, "from": start})
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?{query}", None, a)
        assert st == 200, r
        chunk = r["chunk"]
        if r.get("start") != start or len(chunk) > limit or any(e.get("room_id") != room for e in chunk):
            raise AssertionError(f"invalid history page for {room} from {start} with limit {limit}")
        return messages(chunk), r.get("end")

    sent = [say(n, word) for n, word in enumerate(["one", "two", "three"])]
    pos, first = sync()
    initial = messages(first.get("timeline", []))
    check(initial == sent, f"the first timeline has the three sent messages in order ({initial})")
    check(bool(first.get("prev_batch")), f"the first answer has a prev_batch ({first.get('prev_batch')})")

    latest = say(3, "four")
    ids = [event_id for event_id, _, _ in [*sent, latest]]
    check(all(isinstance(i, str) and i for i in ids) and len(set(ids)) == 4,
          f"the four sends returned distinct event IDs ({ids})")
    _, room_now = sync(pos)
    timeline = messages(room_now.get("timeline", []))
    check(timeline == [latest] and not room_now.get("limited"),
          f"the next timeline contains just the new message and is unlimited ({timeline})")
    token = room_now.get("prev_batch")
    check(bool(token), f"the incremental answer has a prev_batch ({token})")
    if not token:
        return

    expected = sent[::-1]
    older, _ = page(token, 20)
    check(older == expected, f"paging back returns the three earlier messages in reverse order ({older})")
    recent, end = page(token, 2)
    check(recent == expected[:2] and bool(end) and end != token,
          f"the short page returns two messages and advances ({recent}, end {end})")
    if end and end != token:
        rest, _ = page(end, 20)
        check(recent + rest == expected, f"the next page completes the history without gaps or repeats ({rest})")


if __name__ == "__main__":
    run_lab(["mock"], run)
