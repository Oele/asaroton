#!/usr/bin/env python3
"""Moving, disabling or removing a pusher or switching its format stops stale pushes.
Transferring the same key to another session preserves only fresh deliveries.
Logging out, redacting messages, leaving a room, locking an account or ignoring a sender also stops stale pushes.
Changing a display name preserves queued pushes in a room the user stays in.

Usage: scripts/queuedpushtest.py [--keep]
"""
import threading
import time
from contextlib import nullcontext
from functools import partial
from urllib.parse import quote

from fedlab import check, run_lab
from ownsendreadtest import request
from pushlagtest import check_batch, gateway
from roomadminfedtest import admin

ENABLED = "org.matrix.msc3881.enabled"
DEVICE = "org.matrix.msc3881.device_id"


def run(hs, peers):
    _, operator = admin(hs)
    exercise(hs, "move", "alice", "bob")
    exercise(hs, "redact", "carol", "dave")
    exercise(hs, "leave", "eve", "frank")
    exercise(hs, "lock", "grace", "henry", operator=operator)
    exercise(hs, "ignore", "iris", "jack")
    exercise(hs, "format", "leo", "maya")
    exercise(hs, "logout", "nora", "otto")
    exercise(hs, "disable", "paul", "quinn", operator=operator)
    exercise(hs, "remove", "rose", "sam")
    exercise(hs, "handover", "tina", "uma", operator=operator)


def exercise(hs, change, author, member, *, operator=None):
    sender, writer = hs.register(author)
    recipient, reader = hs.register(member)
    prefix = "" if change == "move" else change + "-"
    phone, second = prefix + "phone", prefix + "witness"
    api = "/_matrix/client/v3"
    invitees = {recipient: reader}
    fresh_sender, fresh_writer = sender, writer
    if change == "ignore":
        fresh_sender, fresh_writer = hs.register("kate")
        invitees[fresh_sender] = fresh_writer

    def joined_room():
        body = {"preset": "private_chat", "invite": list(invitees)}
        rid = request(hs, "POST", api + "/createRoom", body, writer)["room_id"]
        for token in invitees.values():
            request(hs, "POST", api + "/join/" + quote(rid, safe=""), {}, token)
        return rid

    room = joined_room()
    fresh_room = joined_room() if change == "leave" else room
    path = f"{api}/rooms/{quote(room, safe='')}"
    if change == "lock":
        lock_path = "/_matrix/client/v1/admin/lock/" + quote(recipient, safe="")
    elif change in ("disable", "handover"):
        features = "/_synapse/admin/v1/experimental_features/" + quote(recipient, safe="")
        request(hs, "PUT", features, {"features": {"msc3881": True}}, operator)

    def login():
        return request(hs, "POST", api + "/login", {
            "type": "m.login.password", "identifier": {"type": "m.id.user", "user": member}, "password": "pwpwpwpw",
        })["access_token"]

    def pushers(token):
        rows = request(hs, "GET", api + "/pushers", token=token)["pushers"]
        return sorted((p["app_id"], p["pushkey"]) for p in rows)

    def logged_out(token):
        status, error = hs.req("GET", api + "/account/whoami", None, token)
        return status == 401 and error.get("errcode") == "M_UNKNOWN_TOKEN"

    other = reader
    if change in ("logout", "disable", "handover"):
        other = login()
        primary = request(hs, "GET", api + "/account/whoami", token=reader)
        secondary = request(hs, "GET", api + "/account/whoami", token=other)
        check(primary["user_id"] == secondary["user_id"] == recipient
              and primary["device_id"] != secondary["device_id"],
              f"the {change} phone and witness belong to different sessions of the same reader")

    def register(key, port, *, token=reader, id_only=False, enabled=None):
        data = {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"}
        if change == "format":
            data["tag"] = key
        if id_only:
            data["format"] = "event_id_only"
        body = {
            "app_id": "test.lag", "pushkey": key, "kind": "http", "app_display_name": "Test",
            "device_display_name": key, "lang": "en", "data": data,
        }
        if enabled is not None:
            body[ENABLED] = enabled
        request(hs, "POST", api + "/pushers/set", body, token)

    def send(txn, target=room, token=writer):
        url = f"{api}/rooms/{quote(target, safe='')}/send/m.room.message/{txn}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": txn}, token)["event_id"]

    received = threading.Condition()
    release = threading.Event()
    expired = threading.Event()
    old, new, witness = [], [], []
    removals = set()

    def record(log, notice):
        with received:
            log.append((notice, time.monotonic()))
            hold = log is old and len(log) == 1
            received.notify_all()
        if hold:
            if not release.wait(10):
                expired.set()
            return 503
        return 200

    def ids(log):
        return [notice.get("event_id") for notice, _ in log]

    def check_devices(phone_device, label, *, enabled=True):
        rows = request(hs, "GET", api + "/pushers", token=other)["pushers"]
        by_key = {p["pushkey"]: p for p in rows}
        check(len(rows) == 2 and set(by_key) == {phone, second}
              and all(p["app_id"] == "test.lag" for p in rows)
              and by_key[phone].get(DEVICE) == phone_device
              and by_key[phone].get(ENABLED) is enabled
              and by_key[second].get(DEVICE) == secondary["device_id"]
              and by_key[second].get(ENABLED) is True, label)

    replace = change in ("move", "logout", "remove")
    with (gateway(partial(record, old)) as original,
          (gateway(partial(record, new)) if replace else nullcontext()) as replacement,
          gateway(partial(record, witness)) as observer):
        register(phone, original)
        register(second, observer, token=other)
        try:
            first = send("first")
            with received:
                if not received.wait_for(lambda: first in ids(old), timeout=5):
                    raise AssertionError("the original gateway never received the first message")
            queued = send("queued")
            expected = [first, queued]
            if change == "leave":
                before_rename = send("before-rename", fresh_room)
                expected.append(before_rename)
            # The worker selects both pushers together for each event.
            with received:
                ready = received.wait_for(lambda: ids(witness) == expected, timeout=5)
                label = "the witness" if change == "move" else f"the {change} witness"
                check(ready and ids(old) == [first] and not expired.is_set(),
                      f"{label} saw all {len(expected)} messages while the first POST was open")
                if not ready:
                    return
                if change == "redact":
                    check([n.get("content", {}).get("body") for n, _ in witness] == ["first", "queued"],
                          "the witness received both original bodies before redaction")
            if change == "redact":
                for name, event in (("first", first), ("queued", queued)):
                    target = quote(event, safe="")
                    url = f"{path}/redact/{target}/remove-{name}"
                    removal = request(hs, "PUT", url, {}, writer)["event_id"]
                    removals.add(removal)
                    data = request(hs, "GET", f"{path}/event/{target}", token=reader)
                    cause = data.get("unsigned", {}).get("redacted_because", {})
                    check(data.get("content") == {} and cause.get("event_id") == removal and not expired.is_set(),
                          f"the {name} message was redacted before the gateway returned 503")
            elif change == "leave":
                request(hs, "POST", path + "/leave", {}, reader)
                joined = request(hs, "GET", api + "/joined_rooms", token=reader)["joined_rooms"]
                check(room not in joined and fresh_room in joined and not expired.is_set(),
                      "the reader left the first room and stayed in the second before the 503")
                user = quote(recipient, safe="")
                request(hs, "PUT", f"{api}/profile/{user}/displayname", {"displayname": "Franklin"}, reader)
                state = f"{api}/rooms/{quote(fresh_room, safe='')}/state/m.room.member/{user}"
                current = request(hs, "GET", state, token=reader)
                check(current.get("membership") == "join" and current.get("displayname") == "Franklin"
                      and not expired.is_set(), "the second room showed the new display name before the 503")
            elif change == "lock":
                request(hs, "PUT", lock_path, {"locked": True}, operator)
                status, error = hs.req("GET", api + "/account/whoami", None, reader)
                check(status == 401 and error.get("errcode") == "M_USER_LOCKED" and not expired.is_set(),
                      "the reader's session was locked before the 503")
                release.set()
                # No push can mark the end of the queue while locked. Allow the
                # one-second retry delay, then check both queues through unlock.
                with received:
                    received.wait_for(lambda: len(old) >= 3, timeout=4)
                    check(ids(old) == [first], "neither the retry nor the queued push reached the locked account")
                request(hs, "PUT", lock_path, {"locked": False}, operator)
            elif change == "handover":
                # Only the session changes. Even the gateway URL stays the same.
                check_devices(primary["device_id"], "the phone and witness started on separate devices")
                register(phone, original, token=other)
                check_devices(secondary["device_id"], "the second session took over the phone before logout")
                request(hs, "POST", api + "/logout", {}, reader)
                check(logged_out(reader) and not expired.is_set(), "the original session ended before the 503")
                check_devices(secondary["device_id"], "both registrations survived the original session's logout")
            elif change == "disable":
                def set_phone_enabled(enabled):
                    register(phone, original, enabled=enabled)
                    check_devices(primary["device_id"],
                                  f"phone enabled={enabled} and witness enabled on their original devices",
                                  enabled=enabled)

                set_phone_enabled(False)
                disabled = send("disabled")
                expected.append(disabled)
                with received:
                    check(received.wait_for(lambda: ids(witness) == expected, timeout=5) and not expired.is_set(),
                          "the witness received the message sent while the phone was disabled before the 503")
                release.set()
                # Keep the registration disabled through the one-second retry delay.
                with received:
                    received.wait_for(lambda: len(old) > 1, timeout=4)
                    check(ids(old) == [first], "the disabled phone received no further requests")
                set_phone_enabled(True)
            elif change == "ignore":
                ignore = f"{api}/user/{quote(recipient, safe='')}/account_data/m.ignored_user_list"
                request(hs, "PUT", ignore, {"ignored_users": {sender: {}}}, reader)
                for event in (first, queued):
                    status, _ = hs.req("GET", f"{path}/event/{quote(event, safe='')}", None, reader)
                    check(status == 404 and not expired.is_set(),
                          f"the reader could no longer see {event} before the 503")
            elif change == "format":
                # Only the payload format changes. Even the gateway URL stays the same.
                register(phone, original, id_only=True)
            elif change in ("logout", "remove"):
                if change == "logout":
                    request(hs, "POST", api + "/logout", {}, reader)
                    check(logged_out(reader) and not expired.is_set(), "the phone session ended before the 503")
                else:
                    # Same app and session for both keys. Remove just one without logging out.
                    request(hs, "POST", api + "/pushers/set",
                            {"app_id": "test.lag", "pushkey": phone, "kind": None}, reader)
                action = "logout" if change == "logout" else "key removal"
                check(pushers(other) == [("test.lag", second)], f"only the witness pusher remained after {action}")
                after = send(f"after-{change}")
                with received:
                    check(received.wait_for(lambda: after in ids(witness), timeout=5) and not expired.is_set(),
                          f"the witness received a new message after {action} while the phone POST was still open")
                release.set()
                # Leave the key unregistered through the one-second retry delay.
                # Replacing it too soon would hide a stale registration.
                with received:
                    received.wait_for(lambda: len(old) >= 4, timeout=3)
                register(phone, replacement, token=other)
            else:
                register(phone, replacement)
            fresh = send("fresh", fresh_room, fresh_writer)
        finally:
            release.set()

        # A fresh delivery on the same queue settles all earlier attempts.
        destination = new if replace else old
        with received:
            received.wait_for(lambda: fresh in ids(destination) and fresh in ids(witness), timeout=6)

    if change in ("leave", "ignore", "format"):
        sent = {first: (room, sender, "first"), queued: (room, sender, "queued"),
                fresh: (fresh_room, fresh_sender, "fresh")}
        if change == "leave":
            sent[before_rename] = (fresh_room, sender, "before-rename")

        def matches(n, key):
            devices = n.get("devices", [])
            if [(d.get("app_id"), d.get("pushkey")) for d in devices] != [("test.lag", key)]:
                return False
            if change == "format":
                device = devices[0]
                compact = key == phone and n.get("event_id") == fresh
                data = {"tag": key}
                if compact:
                    data["format"] = "event_id_only"
                if (device.get("data") != data
                        or device.get("tweaks") != {"highlight": False, "sound": "default"}):
                    return False
                if compact:
                    return (set(n) == {"event_id", "room_id", "counts", "devices"}
                            and n["room_id"] == room and n["counts"] == {"unread": 3})
            content = n.get("content", {})
            return (n.get("type") == "m.room.message" and content.get("msgtype") == "m.text"
                    and (n.get("room_id"), n.get("sender"), content.get("body")) == sent.get(n.get("event_id")))

        def verify(label, log, expected, key):
            actual = ids(log)
            detail = f"{len(actual)} requests in order" if actual == expected else f"expected {expected}, got {actual}"
            check(actual == expected, f"{label} delivery sequence, {detail}")
            correct = all(matches(n, key) for n, _ in log)
            fields = ("format, device data and tweaks" if change == "format"
                      else "room, sender, message and device")
            check(bool(log) and correct, f"{label} received the right {fields} on every request")

        check(not expired.is_set(), f"the {change} gateway stayed open until release")
        delivered = [first, before_rename, fresh] if change == "leave" else [first, fresh]
        verify(f"{change.title()} gateway", old, delivered, phone)
        verify(f"{change.title()} witness", witness, [*expected, fresh], second)
    elif change in ("logout", "remove"):
        check(not expired.is_set(), f"the phone POST stayed open through {action}")
        check_batch("Logged-out phone" if change == "logout" else "Removed key", old, [first], phone, room, sender)
        device = "other" if change == "logout" else "same"
        check_batch(f"Reused key on the {device} device", new, [fresh], phone, room, sender)
        check_batch(f"{change.title()} witness", witness, [first, queued, after, fresh], second, room, sender)
        if change == "logout":
            request(hs, "POST", api + "/logout/all", {}, other)
            check(logged_out(other), "logout/all ended the witness session")
            check(pushers(login()) == [], "a new login saw neither pusher after logout/all")
    elif change in ("lock", "disable", "handover"):
        check(not expired.is_set(), f"the {change} gateway stayed open until release")
        check_batch(f"{change.title()} gateway", old, [first, fresh], phone, room, sender)
        check_batch(f"{change.title()} witness", witness, [*expected, fresh], second, room, sender)
    elif change == "redact":
        # The redactions themselves are separate events with their own push rules.
        def messages(log):
            return [(n, at) for n, at in log if n.get("event_id") not in removals]

        check(not expired.is_set(), "the redaction gateway stayed open until release")
        check_batch("Redaction gateway", messages(old), [first, fresh], phone, room, sender)
        check_batch("Redaction witness", messages(witness), [first, queued, fresh], second, room, sender)
    else:
        check(not expired.is_set(), "the original request stayed open until release")
        check_batch("Original gateway", old, [first], phone, room, sender)
        check_batch("Replacement gateway", new, [fresh], phone, room, sender)
        check_batch("Witness", witness, [first, queued, fresh], second, room, sender)


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n',
            extra_config='[push]\nbadge = "messages"\n')
