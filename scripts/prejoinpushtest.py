#!/usr/bin/env python3
"""A delayed worker must not push messages sent before the recipient joined.

Ada can read the room's shared history, but only new messages should wake
her device. A later change of display name must not count as a new join.

Usage: scripts/prejoinpushtest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, postgres_only, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import CLASSIC, counts, request, snapshot
from redactpushtest import pause_refresh


def scenario(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    ada, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    api = "/_matrix/client/v3"

    def room():
        rid = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
        return rid, api + "/rooms/" + quote(rid, safe="")

    def set_pusher():
        request(hs, "POST", api + "/pushers/set", {
            "kind": "http", "app_id": "test.join", "pushkey": "ada-key", "lang": "en",
            "app_display_name": "Test", "device_display_name": "Phone",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, reader)

    def send(path, body):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": body}, writer)["event_id"]

    def probe(rid, path, body):
        event = send(path, body)
        notice = wait_push(pushed, arrived, event)
        check(notice["room_id"] == rid and notice["sender"] == bo and notice["content"]["body"] == body
              and [d["pushkey"] for d in notice["devices"]] == ["ada-key"],
              f"{body}: message reached Ada's device")
        return event

    warm, other = room()
    target, path = room()
    request(hs, "POST", other + "/join", {}, reader)
    set_pusher()
    probe(warm, other, "warm up")
    request(hs, "POST", other + "/leave", {}, reader)

    # Setting the pusher again forces a refresh before the next event is read.
    set_pusher()
    with pause_refresh(hs) as blocked:
        old = send(path, "before joining")
        if not wait_for(blocked, 10):
            raise AssertionError("the worker did not wait for the pusher list")
        request(hs, "POST", path + "/join", {}, reader)
        check(blocked(), "Ada joined while the worker was still waiting")

    # A later message on the same queue tells us when to check the gateway.
    latest = probe(target, path, "after joining")
    with arrived:
        delivered = old in pushed
    check(not delivered, f"gateway received the pre-join message: {delivered}, expected False")
    data = snapshot(hs, reader, target, latest, CLASSIC)
    messages = [e["event_id"] for e in data["timeline"]["events"] if e["type"] == "m.room.message"]
    check(messages == [old, latest], "shared history still shows both messages")
    actual = counts(data["unread_notifications"])
    check(actual == (1, 0), f"after joining: classic counts {actual}, expected (1, 0)")

    set_pusher()
    with pause_refresh(hs) as blocked:
        earlier = send(path, "before rename")
        if not wait_for(blocked, 10):
            raise AssertionError("the worker did not wait for the pusher list")
        user = quote(ada, safe="")
        request(hs, "PUT", f"{api}/profile/{user}/displayname", {"displayname": "Augusta"}, reader)
        member = request(hs, "GET", f"{path}/state/m.room.member/{user}", token=reader)
        check(member["membership"] == "join" and member["displayname"] == "Augusta" and blocked(),
              "Ada changed her name while the worker was still waiting")

    probe(target, path, "after rename")
    with arrived:
        delivered = earlier in pushed
    check(delivered, "the message sent before the rename also reached Ada's device")


if __name__ == "__main__":
    postgres_only("a table lock on pushers pauses the push worker")
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
