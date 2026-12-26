#!/usr/bin/env python3
"""Probe a second room's push badge before sync can refresh thread counts.

A display name change preserves unread replies. A real rejoin clears them
even when a room-wide receipt predates the absence.

Usage: scripts/membershipbadgetest.py [--keep]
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
        history = {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}
        rid = request(hs, "POST", api + "/createRoom",
                      {"preset": "public_chat", "initial_state": [history]}, writer)["room_id"]
        path = api + "/rooms/" + quote(rid, safe="")
        request(hs, "POST", path + "/join", {}, reader)
        return rid, path

    source, a = room()
    target, b = room()

    def send(path, token, body, **extra):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": body, **extra}, token)["event_id"]

    root = send(a, reader, "root")

    def mention(body):
        return send(a, writer, body, **{
            "m.mentions": {"user_ids": [ada]},
            "m.relates_to": {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
                             "m.in_reply_to": {"event_id": root}},
        })

    def read(path, event, kind, data):
        request(hs, "POST", f"{path}/receipt/{kind}/{quote(event, safe='')}", data, reader)

    request(hs, "POST", api + "/pushers/set", {
        "kind": "http", "app_id": "test.membership", "pushkey": "ada-key", "lang": "en",
        "app_display_name": "Test", "device_display_name": "Phone",
        "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
    }, reader)

    def badge(stage, event, rid, expected):
        notice = wait_push(pushed, arrived, event)
        devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
        actual = notice["counts"]["unread"]
        check(notice["room_id"] == rid and notice["sender"] == bo and devices == [("test.membership", "ada-key")]
              and type(actual) is int and actual == expected,
              f"{stage}: badge for {event} was {actual}, expected {expected}")

    def probe(stage, unread):
        # No client sync between the change in A and the badge calculation for B.
        event = send(b, writer, "probe")
        badge(stage, event, target, 1 + (unread or 0))
        joined = None

        def caught_up():
            nonlocal joined
            joined = request(hs, "GET", CLASSIC, token=reader)["rooms"]["join"]
            return any(e["event_id"] == event for e in joined[target]["timeline"]["events"])

        if not wait_for(caught_up, 10):
            raise AssertionError(f"{stage}: sync never reached {event}")
        actual = {rid: counts(data["unread_notifications"]) for rid, data in joined.items()}
        expected = {target: (1, 0)}
        if unread is not None:
            expected[source] = (unread, unread)
        check(actual == expected, f"{stage}: sync counts {actual}, expected {expected}")
        read(b, event, "m.read", {})

    badge("initial mention", mention("before rename"), source, 1)
    profile = api + "/profile/" + quote(ada, safe="") + "/displayname"
    request(hs, "PUT", profile, {"displayname": "Augusta"}, reader)
    member = request(hs, "GET", a + "/state/m.room.member/" + quote(ada, safe=""), token=reader)
    check(member.get("membership") == "join" and member.get("displayname") == "Augusta",
          "the new display name reached the source room")
    probe("profile edit without receipts", 1)
    read(a, root, "m.read", {"thread_id": "main"})
    probe("public main receipt", 1)
    read(a, root, "m.read.private", {})
    probe("private room receipt before leaving", 1)

    request(hs, "POST", a + "/leave", {}, reader)
    hidden = mention("while away")
    probe("while away", None)
    request(hs, "POST", a + "/join", {}, reader)
    probe("after rejoin", 0)
    reply = mention("after rejoin")
    badge("new mention", reply, source, 1)
    probe("after new mention", 1)
    read(a, reply, "m.read.private", {"thread_id": root})
    probe("after private thread receipt", 0)
    with arrived:
        check(hidden not in pushed, "the hidden mention never reached the gateway")


if __name__ == "__main__":
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.0/8"]\n',
            extra_config='[push]\nbadge = "messages"\n')
