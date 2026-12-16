#!/usr/bin/env python3
"""Compare classic and sliding highlight counts with the push sent to a device.

Ada's rule assigns highlight twice. Check both orders and a message with
no highlight tweak. A receipt between sends leaves just one message unread.

Usage: scripts/highlighttest.py [--keep]
"""
import uuid
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import CLASSIC, SLIDING, counts, request, snapshot


def scenario(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    _, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")
    request(hs, "POST", path + "/join", {}, reader)
    request(hs, "POST", api + "/pushers/set", {
        "kind": "http", "app_id": "test.highlight", "pushkey": "ada-key", "lang": "en",
        "app_display_name": "Test", "device_display_name": "Phone",
        "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
    }, reader)

    rule = api + "/pushrules/global/override/messages"
    on = {"set_tweak": "highlight"}
    off = {"set_tweak": "highlight", "value": False}
    request(hs, "PUT", rule, {
        "conditions": [{"kind": "event_match", "key": "type", "pattern": "m.room.message"}],
        "actions": ["notify", on, off],
    }, reader)

    def probe(label, actions, highlight):
        stored = request(hs, "GET", rule + "/actions", token=reader)["actions"]
        check(stored == actions, f"{label}: stored actions {stored}, expected {actions}")
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        event = request(hs, "PUT", url, {"msgtype": "m.text", "body": label}, writer)["event_id"]
        notice = wait_push(pushed, arrived, event)
        device, = notice["devices"]
        tweaks = device["tweaks"]
        priority = "high" if highlight else "low"
        badge = notice["counts"]["unread"]
        check(notice["room_id"] == room and notice["sender"] == bo and device["pushkey"] == "ada-key"
              and tweaks["highlight"] is highlight and "sound" not in tweaks and notice["prio"] == priority
              and type(badge) is int and badge == 1,
              f"{label}: push {tweaks}, priority {notice['prio']}, badge {badge}, expected {highlight}, {priority}, 1")

        # Classic sync can include receipts from earlier probes.
        data = None

        def caught_up():
            nonlocal data
            data = request(hs, "GET", CLASSIC, token=reader)["rooms"]["join"][room]
            return any(e["event_id"] == event for e in data["timeline"]["events"])

        if not wait_for(caught_up, 10):
            raise AssertionError(f"{label}: sync never reached {event}")
        expected = (1, int(highlight))
        total = counts(data["unread_notifications"])
        check(total == expected, f"{label}: classic counts {total}, expected {expected}")
        sliding = snapshot(hs, reader, room, event, SLIDING)
        top, nested = counts(sliding), counts(sliding["unread_notifications"])
        check(top == nested == expected, f"{label}: sliding counts {top} and {nested}, expected {expected}")
        request(hs, "POST", f"{path}/receipt/m.read/{quote(event, safe='')}", {"thread_id": "main"}, reader)

    probe("highlight then clear", ["notify", on, off], False)
    request(hs, "PUT", rule + "/actions", {"actions": ["notify", off, on]}, reader)
    probe("clear then highlight", ["notify", off, on], True)
    request(hs, "PUT", rule + "/actions", {"actions": ["notify"]}, reader)
    probe("no highlight tweak", ["notify"], False)


if __name__ == "__main__":
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
