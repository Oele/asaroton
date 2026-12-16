#!/usr/bin/env python3
"""Check unread counts after subscribing and unsubscribing in an idle room.

Ada's custom push rule silences replies to subscribed threads. She subscribes
before Bo replies so the first count proves the condition works. A second
device then changes only the subscription, leaving both messages unread.

Usage: scripts/subscriptionreadtest.py [--keep]
"""
import urllib.parse
import uuid

from fedlab import check, run_lab
from ownsendreadtest import CLASSIC, SLIDING, THREADED, counts, request, snapshot


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    _, writer = hs.register("bo")
    api = "/_matrix/client/v3"
    other = request(hs, "POST", api + "/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": "ada"}, "password": "pwpwpwpw",
    })["access_token"]
    first = request(hs, "GET", api + "/account/whoami", token=reader)
    second = request(hs, "GET", api + "/account/whoami", token=other)
    devices = first["device_id"], second["device_id"]
    check(first["user_id"] == second["user_id"] == ada
          and all(isinstance(d, str) and d for d in devices) and devices[0] != devices[1],
          "Ada reads and changes subscriptions on distinct devices")
    room = request(hs, "POST", api + "/createRoom",
                   {"preset": "private_chat", "invite": [ada]}, writer)["room_id"]
    encoded = urllib.parse.quote(room, safe="")
    path = f"{api}/rooms/{encoded}"
    request(hs, "POST", path + "/join", {}, reader)
    request(hs, "PUT", api + "/pushrules/global/override/mute-subscribed", {
        "conditions": [{"kind": "io.element.msc4306.thread_subscription", "subscribed": True}],
        "actions": [],
    }, other)

    def send(text, extra):
        body = {"msgtype": "m.text", "body": text, **extra}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, body, writer)["event_id"]

    root = send("root", {})
    subscription = (f"/_matrix/client/unstable/io.element.msc4306/rooms/{encoded}"
                    f"/thread/{urllib.parse.quote(root, safe='')}/subscription")
    request(hs, "PUT", subscription, {}, other)
    reply = send("reply", {"m.relates_to": {"rel_type": "m.thread", "event_id": root,
                                            "is_falling_back": True, "m.in_reply_to": {"event_id": root}}})
    cold = snapshot(hs, reader, room, reply, THREADED)
    check(counts(cold["unread_notifications"]) == (1, 0) and not cold.get("unread_thread_notifications"),
          "only the root notifies when Ada subscribes before the reply")

    def classic(stage, view, since, subscribed, *, quiet=False):
        url = view if since is None else view + "&" + urllib.parse.urlencode({"since": since})
        result = request(hs, "GET", url, token=reader)
        joined = result["rooms"].get("join", {})
        token = result["next_batch"]
        threaded = view == THREADED
        label = f"{stage}, {'threaded' if threaded else 'combined'}"
        if quiet:
            check(not joined, f"after {label} the unchanged room is omitted")
            return token
        if room not in joined:
            check(False, f"{label} missing room with updated counts")
            return token
        data = joined[room]
        if since is not None:
            check(not data["timeline"]["events"] and not data["ephemeral"]["events"]
                  and not data["account_data"]["events"]
                  and not any(e["type"] == "m.push_rules" for e in result["account_data"]["events"]),
                  f"{label} no room activity or push rule changes")
        main = counts(data["unread_notifications"])
        threads = {k: counts(v) for k, v in data.get("unread_thread_notifications", {}).items()}
        expected = ((1, 0), {})
        if not subscribed:
            expected = ((1, 0), {root: (1, 0)}) if threaded else ((2, 0), {})
        check((main, threads) == expected, f"{label} unread {(main, threads)}, expected {expected}")
        return token

    def sliding(stage, pos, subscribed, *, quiet=False):
        extension = "io.element.msc4308.thread_subscriptions"
        listing = {"ranges": [[0, 0]], "timeline_limit": 3, "required_state": []}
        body = {"conn_id": "room-list", "lists": {"all": listing}, "extensions": {extension: {"enabled": True}}}
        url = SLIDING if pos is None else SLIDING + "&" + urllib.parse.urlencode({"pos": pos})
        result = request(hs, "POST", url, body, reader)
        if not isinstance(result["pos"], str) or not result["pos"]:
            raise AssertionError(f"{stage} missing sliding sync position")
        rooms = result.get("rooms", {})
        changes = result.get("extensions", {}).get(extension, {})
        if quiet:
            check(not rooms and not changes, f"after {stage} sliding sync omits the room and subscription")
            return result["pos"]
        state = "subscribed" if subscribed else "unsubscribed"
        check(root in changes.get(state, {}).get(room, {}), f"{stage} sliding sync reports {state}")
        if room not in rooms:
            check(False, f"{stage} sliding sync missing room with updated counts")
            return result["pos"]
        data = rooms[room]
        if pos is None:
            messages = [e["event_id"] for e in data["timeline"] if e["type"] == "m.room.message"]
            check(data.get("initial") is True and messages == [root, reply], "sliding sync starts with both messages")
        else:
            check(data.get("initial", False) is False and not data.get("timeline"),
                  f"{stage} sliding sync has no reset or new timeline events")
        top = counts(data)
        nested = counts(data["unread_notifications"])
        expected = (1, 0) if subscribed else (2, 0)
        check(top == nested == expected, f"{stage} sliding totals {top} and {nested}, expected {expected}")
        return result["pos"]

    since = {view: classic("warm cache", view, None, True) for view in (CLASSIC, THREADED)}
    pos = sliding("warm cache", None, True)
    for stage, subscribed in (("unsubscribe", False), ("resubscribe", True)):
        if subscribed:
            request(hs, "PUT", subscription, {}, other)
        else:
            request(hs, "DELETE", subscription, token=other)
        pos = sliding(stage, pos, subscribed)
        pos = sliding(stage, pos, subscribed, quiet=True)
        for view in (CLASSIC, THREADED):
            token = classic(stage + " incremental", view, since[view], subscribed)
            since[view] = classic(stage, view, token, subscribed, quiet=True)
            classic(stage + " full", view, None, subscribed)


if __name__ == "__main__":
    run_lab([], scenario)
