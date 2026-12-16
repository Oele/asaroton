#!/usr/bin/env python3
"""Regression test: a room subscribed again after a gap gets its timeline whole again (tracker #103).

    scripts/ssresubscribetest.py [URL]      (a server with open registration; without URL it starts its own)

On one sliding sync connection:

1. a list with `timeline_limit` 1 sends room R with its last message, `limited`;
2. a subscription to R with `timeline_limit` 20 sends R's latest events (`expanded_timeline`);
3. the subscription is dropped and two messages are sent: the list sends R with the last one only,
   `limited` (a gap: matrix-rust-sdk drops what it held of R before it);
4. R is subscribed again with `timeline_limit` 20: it must come at once, with its latest events,
   the one in the gap among them, and `expanded_timeline` (MSC4186, "Changes to timeline_limit":
   the server has not sent all of the latest 20 events).

Asaroton remembered the longest timeline it ever sent for R and sent nothing in step 4. And the
other way round: dropping the subscription and taking it again with no gap in between sends no
old events again. Finally, 21 new messages exceed the expanded timeline by one. Use the
returned `prev_batch` to recover the rest and check IDs, senders and text across the boundary.
"""
import json
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from functools import partial

from fedlab import serve_url

SYNC = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
LIMIT = 20


def request(hs, method, path, body=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(hs + path, data=None if body is None else json.dumps(body).encode(),
                                 method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            if r.status != 200:
                raise AssertionError(f"{method} {path}: HTTP {r.status}")
            return json.load(r)
    except urllib.error.HTTPError as e:
        sys.exit(f"{method} {path}: {e.code} {e.read().decode()[:300]}")


def messages(events):
    return [(e.get("event_id"), e.get("sender"), e["content"].get("body"))
            for e in events if e.get("type") == "m.room.message"]


def run(call):
    r = call("POST", "/_matrix/client/v3/register",
             {"username": f"resub{secrets.token_hex(4)}", "password": secrets.token_urlsafe(16),
              "auth": {"type": "m.login.dummy"}})
    token, sender = r["access_token"], r["user_id"]
    room = call("POST", "/_matrix/client/v3/createRoom", {"name": "resubscribe"}, token)["room_id"]
    path = "/_matrix/client/v3/rooms/" + urllib.parse.quote(room, safe="")
    sent = []
    ids = set()

    def send(count):
        for _ in range(count):
            text = f"m{len(sent)}"
            reply = call("PUT", f"{path}/send/m.room.message/{secrets.token_hex(8)}",
                         {"msgtype": "m.text", "body": text}, token)
            event_id = reply.get("event_id")
            if not isinstance(event_id, str) or not event_id or event_id in ids:
                raise AssertionError(f"invalid or reused event ID for {text}")
            ids.add(event_id)
            sent.append((event_id, sender, text))

    pos = None
    positions = set()

    def sync(label, subscribe, expected, *, limited=False, expanded=False, timeout=0):
        nonlocal pos
        state = [["m.room.name", ""]]
        body = {"conn_id": "resub",
                "lists": {"all": {"ranges": [[0, 19]], "required_state": state, "timeline_limit": 1}},
                "room_subscriptions": {room: {"required_state": state, "timeline_limit": LIMIT}} if subscribe else {}}
        query = {"timeout": timeout}
        if pos is not None:
            query["pos"] = pos
        started = time.monotonic()
        answer = call("POST", SYNC + "?" + urllib.parse.urlencode(query), body, token)
        elapsed = time.monotonic() - started
        result = answer.get("rooms", {}).get(room, {})
        flags = {"initial": pos is None, "limited": limited, "expanded_timeline": expanded}
        for key, value in flags.items():
            if result.get(key, False) is not value:
                raise AssertionError(f"{label}: expected {key}={value}, got {result.get(key)}")
        pos = answer.get("pos")
        if not isinstance(pos, str) or not pos or pos in positions:
            raise AssertionError(f"{label}: missing or repeated position")
        positions.add(pos)
        events = result.get("timeline", [])
        if len(events) > (LIMIT if subscribe else 1) or messages(events) != expected:
            raise AssertionError(f"{label}: unexpected timeline {messages(events)}")
        prev = result.get("prev_batch")
        if expected and (not isinstance(prev, str) or not prev):
            raise AssertionError(f"{label}: missing prev_batch")
        if expanded and timeout and elapsed > 1.5:
            raise AssertionError(f"{label}: the expanded timeline took {elapsed:.2f}s")
        noun = "message" if len(expected) == 1 else "messages"
        print(f"ok   {label} ({len(expected)} {noun} in {elapsed:.2f}s)")
        return prev

    send(10)
    sync("room list", False, sent[-1:], limited=True)
    sync("first subscription", True, sent, expanded=True)

    sync("unsubscribe before a short gap", False, [])
    send(2)
    sync("list after two messages", False, sent[-1:], limited=True)
    sync("reopen after a short gap", True, sent, expanded=True, timeout=2000)

    sync("unsubscribe before one message", False, [])
    send(1)
    sync("list after one message", False, sent[-1:])
    sync("reopen without a gap", True, [], timeout=1500)

    # The first missed message now falls just outside the expanded timeline.
    sync("unsubscribe before a long gap", False, [])
    send(LIMIT + 1)
    sync("list after a long gap", False, sent[-1:], limited=True)
    prev = sync("reopen after a long gap", True, sent[-LIMIT:], limited=True, expanded=True, timeout=2000)
    query = urllib.parse.urlencode({"dir": "b", "limit": LIMIT, "from": prev})
    page = call("GET", f"{path}/messages?{query}", None, token)
    chunk = page["chunk"]
    if page.get("start") != prev or len(chunk) > LIMIT or any(e.get("room_id") != room for e in chunk):
        raise AssertionError("invalid history page after resubscription")
    if messages(chunk) != sent[:-LIMIT][::-1]:
        raise AssertionError(f"unexpected messages before the expanded timeline: {messages(chunk)}")
    print("ok   the previous page completes the history without omissions or repeats")
    print("all passed")


if __name__ == "__main__":
    run(partial(request, serve_url()))
