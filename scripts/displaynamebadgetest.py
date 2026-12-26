#!/usr/bin/env python3
"""Check push badges before sync when a reader changes her display name.

Ada mutes messages containing her name. Bo's unread thread reply matches
only while she calls herself Augusta. His pushes in a second room reveal
whether the badge includes the reply after each rename.

Usage: scripts/displaynamebadgetest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import CLASSIC, counts, request


def scenario(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    ada, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    api = "/_matrix/client/v3"

    def room():
        rid = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
        path = api + "/rooms/" + quote(rid, safe="")
        request(hs, "POST", path + "/join", {}, reader)
        return rid, path

    source, a = room()
    target, b = room()

    def mute():
        request(hs, "PUT", api + "/pushrules/global/override/mute-name", {
            "conditions": [{"kind": "contains_display_name"}], "actions": [],
        }, reader)

    def rename(name):
        user = quote(ada, safe="")
        request(hs, "PUT", f"{api}/profile/{user}/displayname", {"displayname": name}, reader)
        member = request(hs, "GET", f"{a}/state/m.room.member/{user}", token=reader)
        check(member["membership"] == "join" and member["displayname"] == name, f"Ada is still joined as {name}")

    def send(path, body, **extra):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": body, **extra}, writer)["event_id"]

    def probe(stage, unread):
        # Observe the push first so a sync cannot repair a stale badge.
        event = send(b, "probe")
        notice = wait_push(pushed, arrived, event)
        devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
        badge = notice["counts"]["unread"]
        check(notice["room_id"] == target and notice["sender"] == bo and devices == [("test.name", "ada-key")]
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

    mute()
    request(hs, "POST", api + "/pushers/set", {
        "kind": "http", "app_id": "test.name", "pushkey": "ada-key", "lang": "en",
        "app_display_name": "Test", "device_display_name": "Phone",
        "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
    }, reader)
    root = send(a, "root")
    wait_push(pushed, arrived, root)
    # Keep the room-wide read position fixed across both membership events.
    request(hs, "POST", f"{a}/receipt/m.read/{quote(root, safe='')}", {}, reader)
    reply = send(a, "Hello Augusta", **{"m.relates_to": {
        "rel_type": "m.thread", "event_id": root, "is_falling_back": True, "m.in_reply_to": {"event_id": root},
    }})
    wait_push(pushed, arrived, reply)
    probe("before rename", 1)
    rename("Augusta")
    probe("matching name", 0)
    # Save the identical rule to force a fresh count before the next rename.
    mute()
    probe("fresh count", 0)
    rename("Lovelace")
    probe("nonmatching name", 1)
    request(hs, "POST", f"{a}/receipt/m.read.private/{quote(reply, safe='')}", {"thread_id": root}, reader)
    probe("private thread receipt", 0)


if __name__ == "__main__":
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n',
            extra_config='[push]\nbadge = "messages"\n')
