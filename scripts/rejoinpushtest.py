#!/usr/bin/env python3
"""A delayed worker must skip mentions sent between a leave and a rejoin.

Ada reads the thread root before leaving. Both replies are visible in
shared history when she returns. Only the new one should wake her phone.

Usage: scripts/rejoinpushtest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, postgres_only, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import CLASSIC, counts, request
from redactpushtest import pause_refresh


def scenario(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    ada, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")
    request(hs, "POST", path + "/join", {}, reader)

    def set_pusher():
        request(hs, "POST", api + "/pushers/set", {
            "kind": "http", "app_id": "test.rejoin", "pushkey": "ada-key", "lang": "en",
            "app_display_name": "Test", "device_display_name": "Phone",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, reader)

    def send(text, thread=None):
        body = {"msgtype": "m.text", "body": text}
        if thread:
            body["m.mentions"] = {"user_ids": [ada]}
            body["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread, "is_falling_back": True,
                                    "m.in_reply_to": {"event_id": thread}}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, body, writer)["event_id"]

    def classic():
        return request(hs, "GET", CLASSIC, token=reader)["rooms"]["join"][room]

    set_pusher()
    root = send("thread root")
    check(wait_push(pushed, arrived, root)["room_id"] == room, "first visit: root reached the gateway")
    request(hs, "POST", path + "/receipt/m.read/" + quote(root, safe=""), {}, reader)

    def receipt_seen():
        return any(ada in e["content"].get(root, {}).get("m.read", {})
                   for e in classic().get("ephemeral", {}).get("events", []) if e["type"] == "m.receipt")

    check(wait_for(receipt_seen, 10), "Ada read the thread root before leaving")
    request(hs, "POST", path + "/leave", {}, reader)
    # Force the worker to refresh the pusher list before it reads the reply.
    set_pusher()
    with pause_refresh(hs) as blocked:
        missed = send("while away", root)
        if not wait_for(blocked, 10):
            raise AssertionError("the worker did not wait for the pusher list")
        request(hs, "POST", path + "/join", {}, reader)
        check(blocked(), "Ada rejoined while the worker was still waiting")

    # The next reply on the same queue confirms the worker passed the earlier one.
    fresh = send("after returning", root)
    notice = wait_push(pushed, arrived, fresh)
    devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
    check(notice["room_id"] == room and notice["sender"] == bo and devices == [("test.rejoin", "ada-key")],
          "the new mention reached Ada's device")
    with arrived:
        delivered = missed in pushed
    check(not delivered, f"gateway received the mention sent during the absence: {delivered}, expected False")

    data = None

    def caught_up():
        nonlocal data
        data = classic()
        events = data["timeline"]["events"]
        return bool(events) and events[-1]["event_id"] == fresh

    if not wait_for(caught_up, 10):
        raise AssertionError("classic sync did not reach the new mention")
    messages = [e["event_id"] for e in data["timeline"]["events"] if e["type"] == "m.room.message"]
    check(messages == [root, missed, fresh], "shared history shows the root and both replies")
    actual = counts(data["unread_notifications"])
    check(actual == (1, 1), f"after rejoining: classic counts {actual}, expected (1, 1)")


if __name__ == "__main__":
    postgres_only("a table lock on pushers pauses the push worker")
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
