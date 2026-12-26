#!/usr/bin/env python3
"""Check push badges before sync when another room gains or loses a member.

Ada mutes messages in rooms with exactly three members. Dee joins and
leaves the room with an unread thread. Bo probes the badge in a second
room that always has two members.

Usage: scripts/membercountbadgetest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import CLASSIC, counts, request


def scenario(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    _, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    _, cy = hs.register("cy")
    _, dee = hs.register("dee")
    api = "/_matrix/client/v3"

    def room():
        rid = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
        path = api + "/rooms/" + quote(rid, safe="")
        request(hs, "POST", path + "/join", {}, reader)
        return rid, path

    source, a = room()
    target, b = room()
    request(hs, "POST", a + "/join", {}, cy)
    request(hs, "PUT", api + "/pushrules/global/override/mute-three", {
        "conditions": [{"kind": "room_member_count", "is": "3"},
                       {"kind": "event_match", "key": "type", "pattern": "m.room.message"}],
        "actions": [],
    }, reader)
    request(hs, "POST", api + "/pushers/set", {
        "kind": "http", "app_id": "test.membercount", "pushkey": "ada-key", "lang": "en",
        "app_display_name": "Test", "device_display_name": "Phone",
        "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
    }, reader)

    def send(path, body, **extra):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": body, **extra}, writer)["event_id"]

    def probe(stage, members, unread):
        # Wait for the gateway before letting sync refresh the cached counts.
        event = send(b, "probe")
        notice = wait_push(pushed, arrived, event)
        devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
        badge = notice["counts"]["unread"]
        check(notice["room_id"] == target and notice["sender"] == bo and devices == [("test.membercount", "ada-key")]
              and type(badge) is int and badge == 1 + unread,
              f"{stage}: badge for {event} was {badge}, expected {1 + unread}")
        joined = None

        def caught_up():
            nonlocal joined
            joined = request(hs, "GET", CLASSIC, token=reader)["rooms"]["join"]
            return any(e["event_id"] == event for e in joined[target]["timeline"]["events"])

        if not wait_for(caught_up, 10):
            raise AssertionError(f"{stage}: sync never reached {event}")
        sizes = {rid: data["summary"]["m.joined_member_count"] for rid, data in joined.items()}
        check(sizes == {source: members, target: 2}, f"{stage}: room sizes {sizes}, expected {members} and 2")
        actual = {rid: counts(data["unread_notifications"]) for rid, data in joined.items()}
        expected = {source: (unread, 0), target: (1, 0)}
        check(actual == expected, f"{stage}: sync counts {actual}, expected {expected}")
        request(hs, "POST", f"{b}/receipt/m.read/{quote(event, safe='')}", {}, reader)

    root = send(a, "root")
    reply = send(a, "reply", **{"m.relates_to": {"rel_type": "m.thread", "event_id": root,
                                                  "is_falling_back": True, "m.in_reply_to": {"event_id": root}}})
    probe("initially muted", 3, 0)
    request(hs, "POST", a + "/join", {}, dee)
    probe("after join", 4, 2)
    # Force a fresh count with only the thread reply unread before Dee leaves.
    request(hs, "POST", f"{a}/receipt/m.read/{quote(root, safe='')}", {"thread_id": "main"}, reader)
    probe("main receipt", 4, 1)
    request(hs, "POST", a + "/leave", {}, dee)
    probe("after leave", 3, 0)
    request(hs, "POST", a + "/join", {}, dee)
    probe("after rejoin", 4, 1)
    request(hs, "POST", f"{a}/receipt/m.read.private/{quote(reply, safe='')}", {"thread_id": root}, reader)
    probe("private thread receipt", 4, 0)
    with arrived:
        check(root not in pushed and reply not in pushed, "neither muted message reached the gateway")


if __name__ == "__main__":
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.0/8"]\n',
            extra_config='[push]\nbadge = "messages"\n')
