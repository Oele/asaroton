#!/usr/bin/env python3
"""Check push badges when another device subscribes to an unread thread.

Ada mutes replies to threads she has not subscribed to. Bo sends a probe
in another room after each change. The gateway must see the updated badge
before any sync on Ada's devices can refresh her counts.

Usage: scripts/subscriptionbadgetest.py [--keep]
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
    other = request(hs, "POST", api + "/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": "ada"}, "password": "pwpwpwpw",
    })["access_token"]
    first = request(hs, "GET", api + "/account/whoami", token=reader)
    second = request(hs, "GET", api + "/account/whoami", token=other)
    check(first["user_id"] == second["user_id"] == ada and first["device_id"] != second["device_id"],
          "Ada receives pushes and changes subscriptions on distinct devices")

    def room():
        rid = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
        path = api + "/rooms/" + quote(rid, safe="")
        request(hs, "POST", path + "/join", {}, reader)
        return rid, path

    source, a = room()
    target, b = room()

    def send(path, token, body, **extra):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": body, **extra}, token)["event_id"]

    root = send(a, reader, "root")
    subscription = (f"/_matrix/client/unstable/io.element.msc4306/rooms/{quote(source, safe='')}"
                    f"/thread/{quote(root, safe='')}/subscription")
    request(hs, "PUT", api + "/pushrules/global/override/mute-unsubscribed", {
        "conditions": [{"kind": "io.element.msc4306.thread_subscription", "subscribed": False}],
        "actions": [],
    }, other)
    request(hs, "POST", api + "/pushers/set", {
        "kind": "http", "app_id": "test.subscription", "pushkey": "ada-key", "lang": "en",
        "app_display_name": "Test", "device_display_name": "Phone",
        "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
    }, reader)

    def reply(body):
        return send(a, writer, body, **{
            "m.relates_to": {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
                             "m.in_reply_to": {"event_id": root}},
        })

    def probe(stage, unread):
        event = send(b, writer, "probe")
        notice = wait_push(pushed, arrived, event)
        devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
        badge = notice["counts"]["unread"]
        check(notice["room_id"] == target and notice["sender"] == bo and devices == [("test.subscription", "ada-key")]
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

    muted = reply("before subscription")
    probe("initially muted", 0)
    request(hs, "PUT", subscription, {}, other)
    probe("subscribe", 1)
    # A main receipt forces a fresh count while leaving the reply unread.
    request(hs, "POST", f"{a}/receipt/m.read/{quote(root, safe='')}", {"thread_id": "main"}, reader)
    probe("main receipt", 1)
    request(hs, "DELETE", subscription, token=other)
    probe("unsubscribe", 0)
    latest = reply("after unsubscribe")
    probe("another muted reply", 0)
    request(hs, "PUT", subscription, {}, other)
    probe("resubscribe", 2)
    request(hs, "POST", f"{a}/receipt/m.read.private/{quote(latest, safe='')}", {"thread_id": root}, reader)
    probe("private thread receipt", 0)
    with arrived:
        check(muted not in pushed and latest not in pushed, "neither muted reply reached the gateway")


if __name__ == "__main__":
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.0/8"]\n',
            extra_config='[push]\nbadge = "messages"\n')
