#!/usr/bin/env python3
"""A room-wide receipt must not make hidden thread replies count after a rejoin.

Bo mentions Ada while she is away in a room with joined history. Compare the
visible messages and counts in classic and sliding sync. A fresh mention in
the same thread counts, even after Ada changes her display name.

Usage: scripts/rejoinreadtest.py [--keep]
"""
import urllib.parse
import uuid

from fedlab import check, run_lab, wait_for
from ownsendreadtest import CLASSIC, SLIDING, THREADED, counts, request


def exercise(hs, ada, reader, writer, kind):
    api = "/_matrix/client/v3"
    initial = {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}
    room_id = request(hs, "POST", api + "/createRoom",
                      {"preset": "public_chat", "initial_state": [initial]}, writer)["room_id"]
    path = api + "/rooms/" + urllib.parse.quote(room_id, safe="")
    request(hs, "POST", path + "/join", {}, reader)

    def send(text, thread=None):
        body = {"msgtype": "m.text", "body": text}
        if thread:
            body["m.mentions"] = {"user_ids": [ada]}
            body["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread, "is_falling_back": True,
                                    "m.in_reply_to": {"event_id": thread}}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, body, writer)["event_id"]

    def read(event):
        url = f"{path}/receipt/{kind}/" + urllib.parse.quote(event, safe="")
        request(hs, "POST", url, {}, reader)

    def classic(url, latest):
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

    root = send("thread root")
    read(root)

    def receipt_seen():
        # The receipt stream can lag behind the event stream.
        before = classic(CLASSIC, root)
        return any(ada in e["content"].get(root, {}).get(kind, {})
                   for e in before.get("ephemeral", {}).get("events", []) if e["type"] == "m.receipt")

    check(wait_for(receipt_seen, 10), f"{kind} on the root before leaving")

    earlier = send("before Ada leaves", root)
    warm = classic(THREADED, earlier)
    cached = warm.get("unread_thread_notifications", {}).get(root, {})
    check(counts(cached) == (1, 1), f"{kind}: one unread mention before leaving")

    request(hs, "POST", path + "/leave", {}, reader)
    hidden = send("while Ada is away", root)
    request(hs, "POST", path + "/join", {}, reader)
    probe = send("after Ada returns")
    visible = [root, earlier, probe]

    def verify(stage, latest, main, threads):
        label = f"{kind}, {stage}"
        split = classic(THREADED, latest)
        plain = classic(CLASSIC, latest)
        body = {"room_subscriptions": {room_id: {"required_state": [], "timeline_limit": 10}}}
        sliding = request(hs, "POST", SLIDING, body, reader)["rooms"][room_id]
        timelines = [split["timeline"]["events"], plain["timeline"]["events"], sliding["timeline"]]
        messages = [[e["event_id"] for e in events if e["type"] == "m.room.message"] for events in timelines]
        check(all(ids == visible and hidden not in ids for ids in messages)
              and sliding["timeline"][-1]["event_id"] == latest,
              f"{label}: expected {visible} without {hidden}, got {messages}")

        actual = counts(split.get("unread_notifications", {}))
        by_root = {key: counts(value) for key, value in split.get("unread_thread_notifications", {}).items()}
        check((actual, by_root) == (main, threads),
              f"{label}: main {actual}, threads {by_root}, expected {main} and {threads}")
        total = tuple(sum(column) for column in zip(main, *threads.values()))
        combined = counts(plain.get("unread_notifications", {}))
        check(combined == total and "unread_thread_notifications" not in plain,
              f"{label}: classic total {combined}, expected {total}")
        top, nested = counts(sliding), counts(sliding.get("unread_notifications", {}))
        check(top == nested == total, f"{label}: sliding totals {top} and {nested}, expected {total}")

    verify("after rejoin", probe, (1, 0), {})
    # Moving the receipt forces a fresh count from before the absence.
    read(earlier)
    verify("fresh count", probe, (1, 0), {})
    reply = send("visible mention", root)
    visible.append(reply)
    verify("new reply", reply, (1, 0), {root: (1, 1)})

    # Move the receipt into the current membership to isolate the profile change.
    # The new join event updates Ada's name but does not start a new membership.
    read(probe)
    verify("before profile change", reply, (0, 0), {root: (1, 1)})
    name = "Augusta" if kind == "m.read" else "Lovelace"
    profile = api + "/profile/" + urllib.parse.quote(ada, safe="") + "/displayname"
    request(hs, "PUT", profile, {"displayname": name}, reader)
    state = request(hs, "GET", path + "/state", token=reader)
    member = next(e for e in state if e["type"] == "m.room.member" and e["state_key"] == ada)
    check(member["content"].get("membership") == "join" and member["content"].get("displayname") == name,
          f"{kind}: Ada is still joined with the new name {name}")
    verify("after profile change", member["event_id"], (0, 0), {root: (1, 1)})


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    _, writer = hs.register("bo")
    for kind in ("m.read", "m.read.private"):
        exercise(hs, ada, reader, writer, kind)


if __name__ == "__main__":
    run_lab([], scenario)
