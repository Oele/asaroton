#!/usr/bin/env python3
"""Check push badges before sync when a sender's room permissions change.

Ada mutes messages from users who can notify the room. Dee grants and
revokes that permission for Bo in one room. Bo always lacks it in the
second room, so his pushes there reveal the unread total across both.

Usage: scripts/powerbadgetest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import CLASSIC, counts, request


def scenario(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    _, owner = hs.register("dee")
    bo, writer = hs.register("bo")
    _, reader = hs.register("ada")
    api = "/_matrix/client/v3"

    def room():
        rid = request(hs, "POST", api + "/createRoom",
                      {"preset": "public_chat", "room_version": "11"}, owner)["room_id"]
        path = api + "/rooms/" + quote(rid, safe="")
        for token in (writer, reader):
            request(hs, "POST", path + "/join", {}, token)
        levels = request(hs, "GET", path + "/state/m.room.power_levels/", token=owner)
        threshold = levels.get("notifications", {}).get("room", 50)
        check(bo not in levels["users"] and levels.get("users_default", 0) < threshold,
              f"Bo starts below the room notification threshold in {rid}")
        return rid, path, levels

    source, a, original = room()
    target, b, _ = room()
    request(hs, "PUT", api + "/pushrules/global/override/mute-room-notifiers", {
        "conditions": [{"kind": "sender_notification_permission", "key": "room"},
                       {"kind": "event_match", "key": "type", "pattern": "m.room.message"}],
        "actions": [],
    }, reader)
    request(hs, "POST", api + "/pushers/set", {
        "kind": "http", "app_id": "test.power", "pushkey": "ada-key", "lang": "en",
        "app_display_name": "Test", "device_display_name": "Phone",
        "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
    }, reader)

    def send(path, body, **extra):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": body, **extra}, writer)["event_id"]

    def probe(stage, unread):
        # Observe the push first so a sync cannot repair a stale badge.
        event = send(b, "probe")
        notice = wait_push(pushed, arrived, event)
        devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
        badge = notice["counts"]["unread"]
        check(notice["room_id"] == target and notice["sender"] == bo and devices == [("test.power", "ada-key")]
              and type(badge) is int and badge == 1 + unread,
              f"{stage}: badge for {event} was {badge}, expected {1 + unread}")
        joined = None

        def caught_up():
            nonlocal joined
            joined = request(hs, "GET", CLASSIC, token=reader)["rooms"]["join"]
            return any(e["event_id"] == event for e in joined[target]["timeline"]["events"])

        if not wait_for(caught_up, 10):
            raise AssertionError(f"{stage}: sync never reached {event}")
        actual = {rid: counts(data["unread_notifications"]) for rid, data in joined.items()}
        expected = {source: (unread, 0), target: (1, 0)}
        check(actual == expected, f"{stage}: sync counts {actual}, expected {expected}")
        request(hs, "POST", f"{b}/receipt/m.read/{quote(event, safe='')}", {}, reader)

    root = send(a, "root")
    wait_push(pushed, arrived, root)
    reply = send(a, "reply", **{"m.relates_to": {"rel_type": "m.thread", "event_id": root,
                                                  "is_falling_back": True, "m.in_reply_to": {"event_id": root}}})
    wait_push(pushed, arrived, reply)
    probe("before grant", 2)
    power = a + "/state/m.room.power_levels/"
    threshold = original.get("notifications", {}).get("room", 50)
    granted = {**original, "users": {**original["users"], bo: threshold}}
    request(hs, "PUT", power, granted, owner)
    probe("after grant", 0)
    # Force a fresh count with only the muted thread reply unread.
    request(hs, "POST", f"{a}/receipt/m.read/{quote(root, safe='')}", {"thread_id": "main"}, reader)
    probe("main receipt", 0)
    request(hs, "PUT", power, original, owner)
    probe("after revoke", 1)
    request(hs, "POST", f"{a}/receipt/m.read.private/{quote(reply, safe='')}", {"thread_id": root}, reader)
    probe("private thread receipt", 0)


if __name__ == "__main__":
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.0/8"]\n',
            extra_config='[push]\nbadge = "messages"\n')
