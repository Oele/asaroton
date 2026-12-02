#!/usr/bin/env python3
"""Sliding sync gives a `prev_batch` with every timeline that has events (tracker #131).

It used to give one only when a room was new to the connection, limited, or widened. A client
that had emptied its cache of a room (the Rust SDK does so for every room when the ignore list
changes) then got the next message without a token to page back from, took it for the start of
the room, and never loaded what came before. Synapse, and asaroton's own `/v3/sync`, give it
in every answer.

Ada writes three messages and syncs; then one more, and the next answer, which is not limited,
must carry a `prev_batch` from which `/messages` backwards gives the three earlier messages and
not the new one.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/ssprevbatchtest.py [--keep]
"""
import urllib.parse

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def run(hs, peers):
    q = urllib.parse.quote
    _, a = hs.register("ada")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"name": "Pages"}, a)
    assert st == 200, r
    room = r["room_id"]

    def say(n, word):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/t{n}", {"msgtype": "m.text", "body": word}, a)
        assert st == 200, r

    def sync(pos=None):
        body = {"conn_id": "pages", "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 10, "required_state": []}}}
        st, r = hs.req("POST", f"{SLIDING}?timeout=0" + (f"&pos={pos}" if pos else ""), body, a)
        assert st == 200, r
        return r["pos"], r.get("rooms", {}).get(room, {})

    def bodies(events):
        return [e["content"].get("body") for e in events if e.get("type") == "m.room.message"]

    for n, word in enumerate(["one", "two", "three"]):
        say(n, word)
    pos, first = sync()
    check(bool(first.get("prev_batch")), f"the first answer has a prev_batch ({first.get('prev_batch')})")

    say(3, "four")
    _, room_now = sync(pos)
    timeline = bodies(room_now.get("timeline", []))
    check(timeline == ["four"] and not room_now.get("limited"), f"the next answer holds the new message alone, not limited ({timeline}, limited {room_now.get('limited')})")
    token = room_now.get("prev_batch")
    check(bool(token), f"and it has a prev_batch ({token})")
    if token:
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=20&from={q(token)}", None, a)
        assert st == 200, r
        older = bodies(r.get("chunk", []))
        check(older == ["three", "two", "one"], f"paging back from it gives what came before, not the new message ({older})")


if __name__ == "__main__":
    run_lab(["mock"], run)
