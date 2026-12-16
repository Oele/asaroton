#!/usr/bin/env python3
"""A remote host withdraws an invitation before the push worker reads it.

Ada sees the invitation come and go in sync while the worker waits. A
later local message on the same queue lets us check for a stale push
before the host invites her again.

Usage: scripts/fedstaleinvitepushtest.py [--keep]
"""
import time
import uuid
from functools import partial
from urllib.parse import quote

from fedlab import check, run_lab, signed_event, wait_for
from ignorereadtest import wait_push, with_gateway
from ownsendreadtest import CLASSIC, request
from redactpushtest import pause_refresh


def scenario(hs, peers):
    with_gateway(hs, partial(exercise, peers["mock"]))


def exercise(mock, hs, port, pushed, arrived):
    ada, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    api = "/_matrix/client/v3"
    local = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
    path = api + "/rooms/" + quote(local, safe="")
    request(hs, "POST", path + "/join", {}, reader)

    def set_pusher():
        request(hs, "POST", api + "/pushers/set", {
            "kind": "http", "app_id": "test.invites", "pushkey": "ada-key", "lang": "en",
            "app_display_name": "Test", "device_display_name": "Phone",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
        }, reader)

    def probe(body):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        event = request(hs, "PUT", url, {"msgtype": "m.text", "body": body}, writer)["event_id"]
        notice = wait_push(pushed, arrived, event)
        check(notice["room_id"] == local and notice["sender"] == bo and notice["content"]["body"] == body
              and [d["pushkey"] for d in notice["devices"]] == ["ada-key"],
              f"{body}: local message reached Ada's device")

    host = f"@host:{mock.name}"
    room = f"!glaze:{mock.name}"
    now = int(time.time() * 1000)
    create_id, create = signed_event(mock.name, mock.key, "ed25519:k1", {
        "type": "m.room.create", "state_key": "", "sender": host, "room_id": room,
        "content": {"room_version": "11"}, "origin_server_ts": now, "depth": 1,
        "auth_events": [], "prev_events": []})

    def member(membership, depth, previous):
        return signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": "m.room.member", "state_key": ada, "sender": host, "room_id": room,
            "content": {"membership": membership}, "origin_server_ts": now + depth, "depth": depth,
            "auth_events": [create_id], "prev_events": [previous]})

    def invite(depth, previous):
        event_id, event = member("invite", depth, previous)
        url = f"/_matrix/federation/v2/invite/{quote(room, safe='')}/{quote(event_id, safe='')}"
        status, reply = mock.fed(hs.fed, "PUT", url, {
            "room_version": "11", "event": event, "invite_room_state": [create]})
        check(status == 200, f"remote invitation accepted ({status}, {reply.get('errcode')})")
        return event_id

    def pending():
        rooms = request(hs, "GET", CLASSIC, token=reader)["rooms"]
        return room in rooms.get("invite", {})

    set_pusher()
    probe("before invitation")
    set_pusher()
    with pause_refresh(hs) as blocked:
        first = invite(2, create_id)
        if not wait_for(blocked, 10):
            raise AssertionError("the worker did not wait for the pusher list")
        check(wait_for(pending, 5) and blocked(), "sync shows the invitation while the worker waits")
        leave_id, leave = member("leave", 3, first)
        status, reply = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}", {
            "origin": mock.name, "origin_server_ts": int(time.time() * 1000), "pdus": [leave], "edus": []})
        check(status == 200 and reply.get("pdus") == {leave_id: {}},
              f"remote withdrawal accepted ({status}, {reply})")
        check(wait_for(lambda: not pending(), 5) and blocked(),
              "the invitation disappeared from sync while the worker still waited")

    probe("after withdrawal")
    with arrived:
        delivered = first in pushed
    check(not delivered, f"gateway received the withdrawn invitation: {delivered}, expected False")

    replacement = invite(4, leave_id)
    check(replacement != first and wait_for(pending, 5), "sync shows the replacement invitation")
    notice = wait_push(pushed, arrived, replacement)
    check(notice["room_id"] == room and notice["sender"] == host and notice["type"] == "m.room.member"
          and notice["user_is_target"] is True and notice["content"]["membership"] == "invite"
          and [d["pushkey"] for d in notice["devices"]] == ["ada-key"],
          "the replacement invitation reached Ada's device")


if __name__ == "__main__":
    run_lab(["mock"], scenario, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
