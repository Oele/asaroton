#!/usr/bin/env python3
"""Profile edits leave unread thread mentions intact within one membership.

Ada rejoins, then changes her name twice. Compare classic and sliding sync
without receipts, with a public main receipt and with private thread receipts.

Usage: scripts/profilereadtest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from ownsendreadtest import CLASSIC, SLIDING, THREADED, counts, request


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    _, writer = hs.register("bo")
    api = "/_matrix/client/v3"
    initial = {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}
    room = request(hs, "POST", api + "/createRoom",
                   {"preset": "public_chat", "initial_state": [initial]}, writer)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")
    request(hs, "POST", path + "/join", {}, reader)

    def send(text, token, extra):
        body = {"msgtype": "m.text", "body": text, **extra}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, body, token)["event_id"]

    # Ada writes every main message so the only unread events are replies.
    root = send("thread root", reader, {})

    def mention(text):
        return send(text, writer, {
            "m.mentions": {"user_ids": [ada]},
            "m.relates_to": {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
                             "m.in_reply_to": {"event_id": root}},
        })

    def rename(name):
        profile = api + "/profile/" + quote(ada, safe="") + "/displayname"
        request(hs, "PUT", profile, {"displayname": name}, reader)
        state = request(hs, "GET", path + "/state", token=reader)
        member = next(e for e in state if e["type"] == "m.room.member" and e["state_key"] == ada)
        check(member["content"].get("membership") == "join" and member["content"].get("displayname") == name,
              f"Ada is still joined as {name}")
        return member["event_id"]

    def classic(url):
        result = request(hs, "GET", url, token=reader)
        return result.get("rooms", {}).get("join", {}).get(room, {})

    def read(event, kind, thread):
        request(hs, "POST", f"{path}/receipt/{kind}/{quote(event, safe='')}", {"thread_id": thread}, reader)

        def seen():
            return any(e["content"].get(event, {}).get(kind, {}).get(ada, {}).get("thread_id") == thread
                       for e in classic(CLASSIC).get("ephemeral", {}).get("events", []) if e["type"] == "m.receipt")

        check(wait_for(seen, 10), f"{kind} scoped to {thread} at {event}")

    def verify(stage, latest, unread):
        def caught_up():
            nonlocal split
            split = classic(THREADED)
            events = split.get("timeline", {}).get("events", [])
            return bool(events) and events[-1]["event_id"] == latest

        split = None
        if not wait_for(caught_up, 10):
            raise AssertionError(f"{stage}: sync did not reach {latest}")
        total = (unread, unread)
        expected = {root: total} if unread else {}
        main = counts(split["unread_notifications"])
        threads = {k: counts(v) for k, v in split.get("unread_thread_notifications", {}).items()}
        check(main == (0, 0) and threads == expected,
              f"{stage}: main {main}, threads {threads}, expected (0, 0) and {expected}")
        plain = classic(CLASSIC)
        combined = counts(plain["unread_notifications"])
        check(combined == total and "unread_thread_notifications" not in plain,
              f"{stage}: classic total {combined}, expected {total}")
        body = {"room_subscriptions": {room: {"required_state": [], "timeline_limit": 1}}}
        sliding = request(hs, "POST", SLIDING, body, reader)["rooms"][room]
        top, nested = counts(sliding), counts(sliding["unread_notifications"])
        check(sliding["timeline"][-1]["event_id"] == latest and top == nested == total,
              f"{stage}: sliding totals {top} and {nested}, expected {total} at {latest}")
        return [e["event_id"] for e in split["timeline"]["events"]]

    previous = mention("before leaving")
    verify("before leaving", previous, 1)
    request(hs, "POST", path + "/leave", {}, reader)
    hidden = mention("while away")
    request(hs, "POST", path + "/join", {}, reader)
    marker = send("back", reader, {})
    ids = verify("after rejoin", marker, 0)
    check(previous in ids and hidden not in ids, "only the reply from Ada's absence is hidden")

    first = mention("first new reply")
    verify("before profile edit", first, 1)
    profile = rename("Augusta")
    verify("profile edit without receipts", profile, 1)

    # Each new scoped read position forces a fresh count.
    read(marker, "m.read", "main")
    verify("public main receipt", profile, 1)
    second = mention("second new reply")
    verify("new reply after profile edit", second, 2)
    profile = rename("Lovelace")
    verify("second profile edit", profile, 2)
    read(first, "m.read.private", root)
    verify("first reply read", profile, 1)
    read(second, "m.read.private", root)
    verify("both replies read", profile, 0)


if __name__ == "__main__":
    run_lab([], scenario)
