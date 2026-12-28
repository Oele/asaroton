#!/usr/bin/env python3
"""The first view of a room starts after a gap in its history, and says so (tracker #559).

A server that was cut off gets the newest events of a room, and what came before them stays away
until somebody asks for it. A mock server writes on in a room where this one missed three messages:

  * someone who has nothing of the room yet gets what came after the gap, `limited`, with a token to
    page back from: in a first classic sync, on both sliding sync endpoints, in the sync that
    follows their join, in a room they left, and where sliding sync gives a longer timeline;
  * also when the view would have held all that is here of the room, or when a filter leaves none of
    its events;
  * of two gaps the newest counts, and a view that ends above the gap is as it was;
  * paging back from there gives every message once. The missed ones come last: what is fetched
    later gets its place below everything that was here;
  * after that, and in a room without a gap, the first view is the whole room and not `limited`.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/firstviewgaptest.py [--keep]
"""
import json
import re

from fedlab import check, run_lab
from outagegaptest import API, FED, History, ask, create, q, say, texts

UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"


def run(hs, peers):
    far = History(peers["far"])
    # What this server misses it is not told of when an event is pushed, but for the last of it.
    known = []
    peers["far"].put_routes[:] = [(re.compile(rf"{FED}/v1/get_missing_events/"), lambda handler, _m, _b: handler.answer(200, {"events": known}))]
    _, a = hs.register("alice")
    _, c = hs.register("carol")

    def written(room, name, after, depth):
        """Two messages of the other server, of which the first follows on three missed ones."""
        missed = far.chain(f"{name} missed ", 3, after, depth)
        ids = far.chain(f"{name} new ", 2, missed[-1], depth + 3)
        known[:] = [far.events[ids[0]]]
        answer = far.push(hs, ids[1])
        assert answer == [{}], answer
        return ids[1]

    def classic(token, room, limit=100, since=None, **timeline):
        given = q(json.dumps({"room": {"include_leave": True, "timeline": {"limit": limit, **timeline}}}))
        r = ask(hs, token, "GET", f"{API}/sync?timeout=0&filter={given}" + (f"&since={since}" if since else ""))["rooms"]
        got = (r.get("join", {}).get(room) or r["leave"][room])["timeline"]
        return texts(got["events"]), got["limited"], got.get("prev_batch")

    def sliding(token, path, room, *limits):
        """The room as a new connection is given it, or with more limits as it is given it at last."""
        pos = None
        for limit in limits:
            wanted = {"timeline_limit": limit, "required_state": [] if path == UNSTABLE else {}}
            body = {"conn_id": f"{limits}", "room_subscriptions": {room: wanted}, **({"pos": pos} if pos and path == V4 else {})}
            r = ask(hs, token, "POST", path + (f"?pos={q(pos)}" if pos and path == UNSTABLE else ""), body)
            pos = r["pos"]
        got = r["rooms"][room]
        return texts(got.get("timeline", [])), bool(got.get("limited")), got.get("prev_batch")

    def views(token, room, limit=100):
        return {"classic sync": classic(token, room, limit), "unstable sliding sync": sliding(token, UNSTABLE, room, limit),
                "/v4/sync": sliding(token, V4, room, limit)}

    def back(room, start, limit=4):
        seen, token = [], start
        while token:
            r = ask(hs, a, "GET", f"{API}/rooms/{q(room)}/messages?dir=b&limit={limit}&from={q(token)}")
            seen += texts(r["chunk"])
            token = r.get("end")
        return seen

    room = create(hs, a)
    since = ask(hs, c, "GET", f"{API}/sync?timeout=0")["next_batch"]
    far.enter(hs, a, room, "finn")
    before = [f"before {n}" for n in (1, 2, 3)]
    last = [say(hs, a, room, text) for text in before][-1]
    print("-- a gap")
    last = written(room, "a", last, 20)
    new = ["a new 1", "a new 2"]
    starts = set()
    for limit, what in ((100, "of the whole room"), (4, "that goes past the gap")):
        for name, (events, limited, start) in views(a, room, limit).items():
            check((events, limited) == (new, True) and start, f"{name}: a first view {what} starts after the gap ({events}, limited: {limited}, {start})")
            starts.add(start)
    for name, (events, limited, start) in views(a, room, 1).items():
        check((events, limited) == (new[1:], True) and start, f"{name}: one that ends above it is as it was ({events}, limited: {limited})")
    for name, path in (("unstable sliding sync", UNSTABLE), ("/v4/sync", V4)):
        events, limited, start = sliding(a, path, room, 1, 100)
        check((events, limited) == (new, True), f"{name}: so does a longer timeline ({events}, limited: {limited})")
    events, limited, start = classic(a, room, types=["m.room.topic"])
    check((events, limited) == ([], True) and start, f"a filter that lets none of the events through does not hide the gap ({events}, limited: {limited}, {start})")

    print("-- somebody who comes and goes")
    ask(hs, c, "POST", f"{API}/join/{q(room)}", {})
    for name, (events, limited, start) in {"classic sync after the join": classic(c, room, since=since), **views(c, room)}.items():
        check((events, limited) == ([*new, "m.room.member"], True) and start, f"{name} starts after the gap ({events}, limited: {limited})")
    ask(hs, c, "POST", f"{API}/rooms/{q(room)}/leave", {})
    events, limited, start = classic(c, room)
    check((events, limited) == ([*new, "m.room.member", "m.room.member"], True) and start, f"after the leave a first sync starts there too, and ends with the leave ({events}, limited: {limited})")

    print("-- a second gap")
    far.look(hs, a)
    last = written(room, "b", last, 30)
    for name, (events, limited, start) in views(a, room).items():
        check((events, limited) == (["b new 1", "b new 2"], True) and start, f"{name} starts after the newest ({events}, limited: {limited})")

    print("-- paging back")
    seen = back(room, start)
    said = [t for t in seen if not t.startswith("m.room.")]
    wanted = ["a new 2", "a new 1", *before[::-1]]
    missed = [f"{gap} missed {n}" for gap in "ab" for n in (1, 2, 3)]
    check([t for t in said if t in wanted] == wanted and sorted(said) == sorted([*wanted, *missed]), f"gives every message once, also the missed ones ({said})")
    everything = sorted([*seen, "b new 1", "b new 2"])
    for name, (events, limited, start) in views(a, room).items():
        check(sorted(events) == everything and not limited, f"{name}: then a first view is the whole room, and not limited ({len(events)} of {len(everything)} events, limited: {limited})")

    print("-- a room without a gap")
    room = create(hs, a)
    say(hs, a, room, "hello")
    for name, (events, limited, start) in views(a, room).items():
        check(events[0] == "m.room.create" and events[-1] == "hello" and not limited, f"{name}: the whole room, not limited ({len(events)} events, limited: {limited})")


if __name__ == "__main__":
    run_lab(["far"], run)
