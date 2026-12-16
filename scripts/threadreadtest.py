#!/usr/bin/env python3
"""A first scoped receipt must leave older notifications in other timelines unread.

Ada reads the same conversation in two rooms. In one she reads a thread first, in
the other the main timeline first. The remaining thread still has a mention in
both cases. Compare classic and sliding sync before and after each read.

Usage: scripts/threadreadtest.py [--keep]
"""
import urllib.parse
import uuid

from fedlab import check, run_lab, wait_for
from ownsendreadtest import CLASSIC, SLIDING, THREADED, counts, request


def exercise(hs, ada, reader, writer, thread_first):
    order = "thread first" if thread_first else "main first"
    room_id = request(hs, "POST", "/_matrix/client/v3/createRoom",
                      {"preset": "private_chat", "invite": [ada]}, writer)["room_id"]
    path = "/_matrix/client/v3/rooms/" + urllib.parse.quote(room_id, safe="")
    request(hs, "POST", path + "/join", {}, reader)

    def send(text, root=None, mention=False):
        body = {"msgtype": "m.text", "body": text}
        if mention:
            body["m.mentions"] = {"user_ids": [ada]}
        if root:
            body["m.relates_to"] = {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
                                    "m.in_reply_to": {"event_id": root}}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, body, writer)["event_id"]

    first = send("first root", mention=True)
    second = send("second root")
    other = send("older reply", second, mention=True)
    reply = send("newer reply", first)
    latest = send("latest main message")
    ids = {first, second, other, reply, latest}
    if len(ids) != 5 or not all(isinstance(e, str) and e for e in ids):
        raise AssertionError("expected five distinct event IDs")

    def read(event, thread=None, kind="m.read"):
        url = f"{path}/receipt/{kind}/" + urllib.parse.quote(event, safe="")
        request(hs, "POST", url, {"thread_id": thread} if thread else {}, reader)

    def classic(url):
        room = None

        def caught_up():
            nonlocal room
            result = request(hs, "GET", url, token=reader)
            room = result.get("rooms", {}).get("join", {}).get(room_id, {})
            events = room.get("timeline", {}).get("events", [])
            return bool(events) and events[-1].get("event_id") == latest

        if not wait_for(caught_up, 10):
            raise AssertionError(f"{url} did not reach {latest} in {room_id}")
        return room

    def verify(stage, main, threads):
        label = f"{order}, {stage}"
        split = classic(THREADED)
        actual = counts(split.get("unread_notifications", {}))
        by_root = {key: counts(value) for key, value in split.get("unread_thread_notifications", {}).items()}
        check((actual, by_root) == (main, threads),
              f"{label}: main {actual}, threads {by_root}, expected {main} and {threads}")

        total = tuple(sum(column) for column in zip(main, *threads.values()))
        plain = classic(CLASSIC)
        combined = counts(plain.get("unread_notifications", {}))
        check(combined == total and "unread_thread_notifications" not in plain,
              f"{label}: classic total {combined}, expected {total}")

        body = {"room_subscriptions": {room_id: {"required_state": [], "timeline_limit": 1}}}
        sliding = request(hs, "POST", SLIDING, body, reader)["rooms"][room_id]
        top, nested = counts(sliding), counts(sliding.get("unread_notifications", {}))
        timeline = [event.get("event_id") for event in sliding.get("timeline", [])]
        check(timeline == [latest] and top == nested == total,
              f"{label}: sliding totals {top} and {nested}, expected {total} at {latest}, got {timeline}")

    both = {first: (1, 0), second: (1, 1)}
    remaining = {second: (1, 1)}
    verify("before receipts", (3, 1), both)
    if thread_first:
        read(reply, first, "m.read.private")
        verify("private thread receipt", (3, 1), remaining)
        read(latest, "main")
    else:
        read(latest, "main")
        verify("public main receipt", (0, 0), both)
        read(reply, first, "m.read.private")
    verify("both scoped receipts", (0, 0), remaining)

    # A room-wide receipt before both replies neither clears nor revives either thread.
    read(second)
    verify("older room-wide receipt", (0, 0), remaining)
    read(latest)
    verify("latest room-wide receipt", (0, 0), {})


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    _, writer = hs.register("bo")
    for thread_first in (True, False):
        exercise(hs, ada, reader, writer, thread_first)


if __name__ == "__main__":
    run_lab([], scenario)
