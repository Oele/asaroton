#!/usr/bin/env python3
"""A delayed worker must not push an invitation that Ada has already answered.

Bo invites Ada again after she declines, then invites her to another room
where she joins. A later push on the same queue shows when we can check
for each stale invitation.

Usage: scripts/staleinvitepushtest.py [--keep]
"""
from urllib.parse import quote

from fedlab import check, postgres_only, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import request
from redactpushtest import pause_refresh


def scenario(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    ada, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    api = "/_matrix/client/v3"

    def room():
        return request(hs, "POST", api + "/createRoom", {"preset": "private_chat"}, writer)["room_id"]

    def path(rid):
        return api + "/rooms/" + quote(rid, safe="")

    def set_pusher():
        request(hs, "POST", api + "/pushers/set", {
            "kind": "http", "app_id": "test.invites", "pushkey": "ada-key", "lang": "en",
            "app_display_name": "Test", "device_display_name": "Phone",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, reader)

    def invite(rid, previous=None):
        request(hs, "POST", path(rid) + "/invite", {"user_id": ada}, writer)
        url = path(rid) + "/members?membership=invite"
        event = None

        def listed():
            nonlocal event
            members = request(hs, "GET", url, token=writer)["chunk"]
            event = next((e["event_id"] for e in members if e["state_key"] == ada), None)
            return event is not None and event != previous

        if not wait_for(listed, 5):
            raise AssertionError(f"no new invitation for Ada in {rid}, got {event}")
        return event

    def expect(rid, event, kind, label):
        notice = wait_push(pushed, arrived, event)
        keys = [d["pushkey"] for d in notice["devices"]]
        matches = notice["type"] == kind
        if kind == "m.room.member":
            matches = matches and notice["user_is_target"] is True and notice["content"]["membership"] == "invite"
        check(notice["room_id"] == rid and notice["sender"] == bo and keys == ["ada-key"]
              and matches,
              f"{label} reached Ada's device")

    warm, retry, accept = room(), room(), room()
    set_pusher()
    expect(warm, invite(warm), "m.room.member", "pending invitation")
    for rid, label in ((retry, "declined and replaced"), (accept, "accepted")):
        # Refresh the pusher list before the worker reads the invitation.
        set_pusher()
        with pause_refresh(hs) as blocked:
            first = invite(rid)
            if not wait_for(blocked, 10):
                raise AssertionError("the worker did not wait for the pusher list")
            if rid == retry:
                request(hs, "POST", path(rid) + "/leave", {}, reader)
                replacement = invite(rid, first)
            else:
                request(hs, "POST", path(rid) + "/join", {}, reader)
            check(blocked(), f"invitation {label} while the worker was still waiting")

        if rid == retry:
            expect(rid, replacement, "m.room.member", "replacement invitation")
        else:
            msg = request(hs, "PUT", path(rid) + "/send/m.room.message/welcome",
                          {"msgtype": "m.text", "body": "Welcome!"}, writer)
            expect(rid, msg["event_id"], "m.room.message", "message after joining")
        with arrived:
            delivered = first in pushed
        check(not delivered, f"gateway received the {label} invitation: {delivered}, expected False")


if __name__ == "__main__":
    postgres_only("a table lock on pushers pauses the push worker")
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
