#!/usr/bin/env python3
"""Answer invitations while one gateway holds a POST and another keeps up.

Usage: scripts/queuedinvitepushtest.py [--keep]
"""
import threading
from functools import partial
from urllib.parse import quote

from fedlab import check, run_lab, wait_for
from ownsendreadtest import request
from pushlagtest import gateway


def run(hs, peers):
    ada, reader = hs.register("ada")
    bo, writer = hs.register("bo")
    api = "/_matrix/client/v3"

    def room():
        return request(hs, "POST", api + "/createRoom", {"preset": "private_chat"}, writer)["room_id"]

    def path(rid):
        return api + "/rooms/" + quote(rid, safe="")

    def register(key, port):
        request(hs, "POST", api + "/pushers/set", {
            "app_id": "test.invites", "pushkey": key, "kind": "http", "app_display_name": "Test",
            "device_display_name": key, "lang": "en",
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

    accepted, replaced = room(), room()
    received = threading.Condition()
    release = threading.Event()
    expired = threading.Event()
    phone, witness = [], []

    def ids(log):
        return [notice.get("event_id") for notice in log]

    def record(log, notice):
        with received:
            log.append(notice)
            hold = log is phone and len(log) == 1
            received.notify_all()
        if hold:
            if not release.wait(12):
                expired.set()
            return 503
        return 200

    def observed(event, *, both=False):
        with received:
            if not received.wait_for(lambda: event in ids(witness) and (not both or event in ids(phone)), timeout=5):
                raise AssertionError(f"missing push for {event}, phone {ids(phone)}, witness {ids(witness)}")

    with gateway(partial(record, phone)) as slow, gateway(partial(record, witness)) as fast:
        register("phone", slow)
        register("witness", fast)
        try:
            first = invite(accepted)
            observed(first, both=True)
            queued = invite(replaced)
            # The worker selects both pushers together for each invitation.
            observed(queued)
            with received:
                check(ids(witness) == [first, queued] and ids(phone) == [first] and not expired.is_set(),
                      "the witness saw both invitations while the first POST was open")

            request(hs, "POST", path(accepted) + "/join", {}, reader)
            request(hs, "POST", path(replaced) + "/leave", {}, reader)
            replacement = invite(replaced, queued)
            observed(replacement)
            welcome = request(hs, "PUT", path(accepted) + "/send/m.room.message/welcome",
                              {"msgtype": "m.text", "body": "Welcome!"}, writer)["event_id"]
            observed(welcome)
            with received:
                check(ids(phone) == [first] and not expired.is_set(),
                      "Ada accepted the first invitation and replaced the second before the 503")
        finally:
            release.set()

        # The welcome message on the same queue settles all earlier attempts.
        with received:
            received.wait_for(lambda: welcome in ids(phone), timeout=6)

    check(not expired.is_set(), "the first invitation request stayed open until release")
    rooms = {first: accepted, queued: replaced, replacement: replaced, welcome: accepted}

    def matches(notice, key):
        event = notice.get("event_id")
        devices = [(d.get("app_id"), d.get("pushkey")) for d in notice.get("devices", [])]
        if (event not in rooms or notice.get("room_id") != rooms[event] or notice.get("sender") != bo
                or devices != [("test.invites", key)]):
            return False
        content = notice.get("content", {})
        if event == welcome:
            return (notice.get("type") == "m.room.message" and content.get("msgtype") == "m.text"
                    and content.get("body") == "Welcome!")
        return (notice.get("type") == "m.room.member" and notice.get("state_key") == ada
                and notice.get("user_is_target") is True and content.get("membership") == "invite")

    def verify(label, log, key, expected):
        actual = ids(log)
        detail = f"{len(actual)} requests in order" if actual == expected else f"expected {expected}, got {actual}"
        check(actual == expected, f"{label} delivery sequence, {detail}")
        check(bool(log) and all(matches(n, key) for n in log),
              f"{label} received the right room, sender, content and device on every request")

    verify("Invitation gateway", phone, "phone", [first, replacement, welcome])
    verify("Invitation witness", witness, "witness", [first, queued, replacement, welcome])


if __name__ == "__main__":
    run_lab([], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
