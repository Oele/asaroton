#!/usr/bin/env python3
"""Sliding sync hands out read receipts for the rooms of a list, also after a lost answer.

A request's `receipts` extension says which rooms it wants receipts for with `lists` and
`rooms`, and each of the two means "all of them" when it is left out. A request that named
only `rooms: ["*"]` (the room subscriptions) used to be read as "and no lists": the rooms of
its lists got no receipts at all, and a reader's mark stayed where the first answer had put
it.

Ben reads on in a room while Ada's client has it in a list. Ada's next answer has to carry
his public receipt, and so does a retry from the same position after a lost answer.
When Ben sends both kinds of receipt for the same event, only he sees the private one.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/ssreceiptstest.py [--keep]
"""
import http.client, json, time, urllib.parse

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
# Ben reads one after the other: a receipt does not go back.
WORDS = ["one", "two", "three", "four", "five", "six", "seven"]


def run(hs, peers):
    q = urllib.parse.quote
    ada, a = hs.register("ada")
    ben, b = hs.register("ben")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"name": "Reads", "invite": [ben]}, a)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/join", {}, b)
    assert st == 200, r
    ids = {}
    for n, word in enumerate(WORDS):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/t{n}", {"msgtype": "m.text", "body": word}, a)
        assert st == 200, r
        ids[word] = r["event_id"]
    assert len(set(ids.values())) == len(WORDS)

    def reads(word, kind="m.read"):
        st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/receipt/{kind}/{q(ids[word])}", {}, b)
        assert st == 200, r

    def sync(extension, pos=None, *, token=a, expect_empty=False):
        # Initial receipts on this endpoint cover only events in the timeline.
        # Show Ben the receipt target. Ada must get updates outside her one-event window.
        limit = len(WORDS) if token == b else 1
        listing = {"ranges": [[0, 10]], "timeline_limit": limit, "required_state": []}
        body = {"conn_id": "room-list", "lists": {"all_rooms": listing}, "extensions": {"receipts": extension}}
        st, r = hs.req("POST", f"{SLIDING}?timeout=0" + (f"&pos={pos}" if pos else ""), body, token)
        assert st == 200, r
        marks = []
        rooms = r.get("extensions", {}).get("receipts", {}).get("rooms", {})
        if expect_empty:
            check(not rooms, f"no receipt rooms outside the requested list ({list(rooms)})")
        for key, event in rooms.items():
            if (key, event.get("room_id"), event.get("type")) != (room, room, "m.receipt"):
                raise AssertionError(f"expected an m.receipt event for {room}, got {key}: {event}")
            for event_id, kinds in event["content"].items():
                for kind, users in kinds.items():
                    if ben in users:
                        if token != b and kind != "m.read":
                            raise AssertionError(f"Ada received Ben's {kind} receipt on {event_id}")
                        marks.append((event_id, kind))
        return r["pos"], marks, body

    reads("one")
    for word, label, extension in (("two", "only `rooms` named", {"enabled": True, "rooms": ["*"]}), ("three", "only `lists` named", {"enabled": True, "lists": ["all_rooms"]}), ("four", "neither named", {"enabled": True})):
        print(f"-- receipts extension with {label}")
        pos, _, _ = sync(extension)
        pos, _, _ = sync(extension, pos)
        reads(word)
        # A missing private receipt would make the visibility check pass vacuously.
        reads(word, "m.read.private")
        _, own, _ = sync(extension, token=b)
        check(sorted(own) == [(ids[word], "m.read"), (ids[word], "m.read.private")],
              f"Ben sees both of his receipts on the same event ({own})")
        _, marks, _ = sync(extension, pos)
        check(marks == [(ids[word], "m.read")], f"Ada sees only Ben's public receipt ({marks})")
        _, marks, _ = sync(extension, pos)
        check(marks == [(ids[word], "m.read")], f"retrying the same position returns only the public receipt ({marks})")

    print("-- the answer to a waiting request is never read")
    extension = {"enabled": True, "rooms": ["*"]}
    pos, _, _ = sync(extension)
    pos, _, body = sync(extension, pos)
    conn = http.client.HTTPConnection("127.0.0.1", hs.client_port, timeout=60)
    conn.request("POST", f"{SLIDING}?timeout=30000&pos={pos}", json.dumps(body), {"Content-Type": "application/json", "Authorization": "Bearer " + a})
    time.sleep(1)
    reads("five")
    time.sleep(2)       # the server answers the waiting request now
    conn.sock.close()   # and the client is gone without having read it
    after, marks, _ = sync(extension, pos)
    check(marks == [(ids["five"], "m.read")], f"after a lost answer Ada still gets the public receipt ({marks})")
    reads("six")
    _, marks, _ = sync(extension, after)
    check(marks == [(ids["six"], "m.read")], f"and the connection goes on from there ({marks})")
    scoped = {"enabled": True, "lists": ["no_such_list"], "rooms": []}
    pos, _, _ = sync(scoped, expect_empty=True)
    reads("seven")
    sync(scoped, pos, expect_empty=True)


if __name__ == "__main__":
    run_lab(["mock"], run)
