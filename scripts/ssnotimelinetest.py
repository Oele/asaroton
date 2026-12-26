#!/usr/bin/env python3
"""Messages that came while a sliding sync connection asked for no timeline are not lost.

A client drops its subscription to a room (`timeline_limit` 20) and keeps the room in a list with a
`timeline_limit` of 0. What is said meanwhile it is neither sent nor told of with `limited`. When
it asks for a timeline again, by subscribing again or with a longer limit for the list, the room's
latest messages come at once, with `expanded_timeline`. Without new messages nothing is sent again.

On both sliding sync endpoints, over a restart of the server too.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/ssnotimelinetest.py [--keep]
"""
import urllib.parse, uuid

from fedlab import check, run_lab

UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"
LIMIT = 20


def run(hs, peers):
    q = urllib.parse.quote
    _, token = hs.register("alice")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"name": "Quiet list"}, token)
    assert st == 200, r
    room = r["room_id"]
    sent = []

    def send(count):
        for _ in range(count):
            path = f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}"
            st, r = hs.req("PUT", path, {"msgtype": "m.text", "body": f"m{len(sent)}"}, token)
            assert st == 200, r
            sent.append(r["event_id"])

    def scenario(v4):
        pos = None

        def sync(label, limit, subscribe, expected, expanded=False):
            """The list with `timeline_limit` `limit`, with or without the subscription."""
            nonlocal pos
            state = {} if v4 else []
            listed = {"required_state": state, "timeline_limit": limit, **({} if v4 else {"ranges": [[0, 19]]})}
            body = {"conn_id": "main", "lists": {"all": listed}}
            if subscribe:
                body["room_subscriptions"] = {room: {"required_state": state, "timeline_limit": LIMIT}}
            path = V4 if v4 else UNSTABLE
            if pos and v4:
                body["pos"] = pos
            elif pos:
                path += f"?pos={q(pos)}"
            st, r = hs.req("POST", path, body, token)
            assert st == 200, (label, st, r)
            pos = r["pos"]
            result = r.get("rooms", {}).get(room, {})
            got = [e["event_id"] for e in result.get("timeline", []) if e["type"] == "m.room.message"]
            check(got == expected and result.get("expanded_timeline", False) is expanded,
                  f"{label}: {len(expected)} messages, expanded {expanded} (got {len(got)}, {result.get('expanded_timeline', False)})")

        sync("subscribed", 0, True, sent[-LIMIT:])
        sync("only in the list", 0, False, [])
        sync("subscribed again, with nothing new", 0, True, [])
        sync("only in the list again", 0, False, [])
        send(2)
        sync("the list shows nothing of two messages", 0, False, [])
        hs.stop()
        hs.start()
        sync("nor after a restart", 0, False, [])
        sync("subscribed again, the two come with those before them", 0, True, sent[-LIMIT:], expanded=True)
        sync("only once", 0, True, [])
        sync("only in the list once more", 0, False, [])
        send(1)
        sync("the list shows nothing of one message", 0, False, [])
        sync("a timeline of one in the list brings it", 1, False, sent[-1:], expanded=True)
        sync("only once", 1, False, [])

    send(LIMIT + 5)
    for v4 in (False, True):
        print(f"-- {'/v4/sync' if v4 else 'the unstable endpoint'}")
        scenario(v4)


if __name__ == "__main__":
    run_lab(["mock"], run)
