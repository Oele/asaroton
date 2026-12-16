#!/usr/bin/env python3
"""Check unread counts after sending in the main timeline and two different threads.

Smaltino found that Ada still had two unread messages after replying to Bo. His next
message brought the count to three. The expected counts were zero and then one.

Each send clears earlier notifications in its own timeline only. Check both users'
counts without sending any receipts. The sum of the main and thread counts must match
the room totals in both classic and sliding sync, including highlights from mentions.

Usage: scripts/ownsendreadtest.py [--keep]
"""
import json
import urllib.parse
import uuid

from fedlab import check, run_lab, wait_for

CLASSIC = "/_matrix/client/v3/sync?timeout=0"
THREADED = CLASSIC + "&" + urllib.parse.urlencode({
    "filter": json.dumps({"room": {"timeline": {"unread_thread_notifications": True}}})
})
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout=0"


def request(hs, method, path, body=None, token=None):
    status, result = hs.req(method, path, body, token)
    if status != 200:
        raise AssertionError(f"{method} {path}: HTTP {status} {result}")
    return result


def counts(data):
    # Both fields are present even at zero. In Python False and True compare equal to 0 and 1.
    pair = data.get("notification_count"), data.get("highlight_count")
    if any(type(n) is not int or n < 0 for n in pair):
        raise AssertionError(f"missing or invalid unread counts: {pair}")
    return pair


def snapshot(hs, token, room_id, event_id, path):
    """Keep the first response that sees the send. Its counts must already be correct."""
    room = None

    def caught_up():
        nonlocal room
        if path == SLIDING:
            body = {"lists": {"all": {"ranges": [[0, 0]], "required_state": [], "timeline_limit": 1}}}
            reply = request(hs, "POST", path, body, token)
            room = reply.get("rooms", {}).get(room_id, {})
            events = room.get("timeline", [])
        else:
            reply = request(hs, "GET", path, token=token)
            room = reply.get("rooms", {}).get("join", {}).get(room_id, {})
            events = room.get("timeline", {}).get("events", [])
            # Neither user has sent a public or private receipt.
            for event in room.get("ephemeral", {}).get("events", []):
                if event.get("type") == "m.receipt" and event.get("content"):
                    raise AssertionError(f"unexpected receipt after {event_id}: {event['content']}")
        ids = [e.get("event_id") for e in events]
        if event_id not in ids:
            return False
        if ids[-1] != event_id or ids.count(event_id) != 1 or (path == SLIDING and len(ids) != 1):
            raise AssertionError(f"expected {event_id} once at the end of {ids}")
        return True

    if not wait_for(caught_up, 10):
        raise AssertionError(f"{path} did not return {event_id} in {room_id}")
    return room


def scenario(hs, peers):
    ada, ada_token = hs.register("ada")
    _, bo_token = hs.register("bo")
    room_id = request(hs, "POST", "/_matrix/client/v3/createRoom",
                      {"preset": "private_chat", "invite": [ada]}, bo_token)["room_id"]
    room = urllib.parse.quote(room_id, safe="")
    request(hs, "POST", f"/_matrix/client/v3/join/{room}", {}, ada_token)
    sent = set()

    def send(token, body, thread_root=None, mention=None):
        content = {"msgtype": "m.text", "body": body}
        if mention:
            content["m.mentions"] = {"user_ids": [mention]}
        if thread_root:
            content["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread_root, "is_falling_back": True,
                                       "m.in_reply_to": {"event_id": thread_root}}
        path = f"/_matrix/client/v3/rooms/{room}/send/m.room.message/{uuid.uuid4().hex}"
        event_id = request(hs, "PUT", path, content, token).get("event_id")
        if not isinstance(event_id, str) or not event_id or event_id in sent:
            raise AssertionError(f"missing or repeated event ID for {body}")
        sent.add(event_id)
        return event_id

    def verify(token, event_id, label, main, threads):
        who = "Ada" if token == ada_token else "Bo"
        step = f"{who} after {label}"
        split = snapshot(hs, token, room_id, event_id, THREADED)
        actual = counts(split.get("unread_notifications", {}))
        by_root = {root: counts(c) for root, c in split.get("unread_thread_notifications", {}).items()}
        check((actual, by_root) == (main, threads),
              f"{step}: main {actual}, threads {by_root}, expected {main} and {threads}")

        total = tuple(sum(column) for column in zip(main, *threads.values()))
        plain = snapshot(hs, token, room_id, event_id, CLASSIC)
        combined = counts(plain.get("unread_notifications", {}))
        check(combined == total and "unread_thread_notifications" not in plain,
              f"{step}: classic total {combined}, expected {total}")

        sliding = snapshot(hs, token, room_id, event_id, SLIDING)
        top = counts(sliding)
        nested = counts(sliding.get("unread_notifications", {}))
        check(top == nested == total, f"{step}: sliding totals {top} and {nested}, expected {total}")

    b1 = send(bo_token, "b1")
    b2 = send(bo_token, "b2, for Ada", mention=ada)
    verify(ada_token, b2, "b2", (2, 1), {})
    a1 = send(ada_token, "a1")
    verify(ada_token, a1, "a1", (0, 0), {})
    verify(bo_token, a1, "a1", (1, 0), {})
    b3 = send(bo_token, "b3")
    verify(ada_token, b3, "b3", (1, 0), {})
    verify(bo_token, b3, "b3", (0, 0), {})

    t1 = send(bo_token, "t1", thread_root=b3, mention=ada)
    verify(ada_token, t1, "t1", (1, 0), {b3: (1, 1)})
    t2 = send(bo_token, "t2", thread_root=b1)
    both = {b3: (1, 1), b1: (1, 0)}
    verify(ada_token, t2, "t2", (1, 0), both)

    # A reply outside the threads leaves both unread. Clear the highlighted thread first.
    a2 = send(ada_token, "a2")
    verify(ada_token, a2, "a2", (0, 0), both)
    a3 = send(ada_token, "a3", thread_root=b3)
    verify(ada_token, a3, "a3", (0, 0), {b1: (1, 0)})
    a4 = send(ada_token, "a4", thread_root=b1)
    verify(ada_token, a4, "a4", (0, 0), {})
    verify(bo_token, a4, "a4", (1, 0), {b3: (1, 0), b1: (1, 0)})


if __name__ == "__main__":
    run_lab([], scenario)
