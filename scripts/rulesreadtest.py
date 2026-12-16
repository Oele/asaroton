#!/usr/bin/env python3
"""Check classic and sliding sync when a second device mutes and unmutes an idle room.

Ada has one unread message in the main timeline and one in a thread. Changing
only her room push rule should update both counts in the same response as
m.push_rules, without waiting for another message or a receipt. The next
poll on the same connection should omit the unchanged room and rules.

Usage: scripts/rulesreadtest.py [--keep]
"""
import urllib.parse
import uuid

from fedlab import check, run_lab
from ownsendreadtest import CLASSIC, SLIDING, THREADED, counts, request, snapshot


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    _, writer = hs.register("bo")
    api = "/_matrix/client/v3"
    login = request(hs, "POST", api + "/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": "ada"}, "password": "pwpwpwpw",
    })
    other = login["access_token"]
    first = request(hs, "GET", api + "/account/whoami", token=reader)
    second = request(hs, "GET", api + "/account/whoami", token=other)
    devices = first["device_id"], second["device_id"]
    check(first["user_id"] == second["user_id"] == ada
          and all(isinstance(d, str) and d for d in devices) and devices[0] != devices[1],
          "Ada reads and changes push rules on distinct devices")
    room = request(hs, "POST", api + "/createRoom",
                   {"preset": "private_chat", "invite": [ada]}, writer)["room_id"]
    encoded = urllib.parse.quote(room, safe="")
    path = f"{api}/rooms/{encoded}"
    rule = f"{api}/pushrules/global/room/{encoded}"
    request(hs, "POST", path + "/join", {}, reader)

    def send(text, extra):
        body = {"msgtype": "m.text", "body": text, **extra}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, body, writer)["event_id"]

    # Plain messages avoid mention rules, which take precedence over room rules.
    root = send("root", {})
    reply = send("reply", {"m.relates_to": {"rel_type": "m.thread", "event_id": root,
                                            "is_falling_back": True, "m.in_reply_to": {"event_id": root}}})
    snapshot(hs, reader, room, reply, CLASSIC)

    def room_rules(events):
        return [e["content"]["global"].get("room", []) for e in events if e["type"] == "m.push_rules"]

    def verify_rules(label, rules, muted):
        # Require one push rules event, allowing unrelated fields on the room rule.
        match rules:
            case [[{"rule_id": target, "enabled": True, "default": False, "actions": []}]]:
                valid = muted and target == room
            case [[]]:
                valid = not muted
            case _:
                valid = False
        check(valid, f"{label}: room rules per m.push_rules event {rules}, expected muted={muted}")

    def sync(view, since):
        url = view if since is None else view + "&" + urllib.parse.urlencode({"since": since})
        result = request(hs, "GET", url, token=reader)
        rules = room_rules(result["account_data"]["events"])
        return result["rooms"].get("join", {}), rules, result["next_batch"]

    def verify(stage, since, muted):
        for view in (CLASSIC, THREADED):
            threaded = view == THREADED
            label = f"{stage}, {'threaded' if threaded else 'combined'}"
            joined, rules, token = sync(view, since)
            if not threaded:
                next_batch = token
            verify_rules(label, rules, muted)
            if room not in joined:
                check(False, f"{label}: missing room with updated counts")
                continue
            data = joined[room]
            if since is not None:
                check(data["timeline"]["events"] == [] and data["ephemeral"]["events"] == []
                      and data["account_data"]["events"] == [], f"{label}: no room activity")
            main = counts(data["unread_notifications"])
            threads = {k: counts(v) for k, v in data.get("unread_thread_notifications", {}).items()}
            expected = ((1, 0), {root: (1, 0)}) if threaded else ((2, 0), {})
            if muted:
                expected = ((0, 0), {})
            check((main, threads) == expected, f"{label}: unread {(main, threads)}, expected {expected}")
        return next_batch

    def sliding(stage, pos, muted, *, quiet=False):
        listing = {"ranges": [[0, 0]], "timeline_limit": 3, "required_state": []}
        body = {"conn_id": "room-list", "lists": {"all": listing},
                "extensions": {"account_data": {"enabled": True}}}
        url = SLIDING if pos is None else SLIDING + "&" + urllib.parse.urlencode({"pos": pos})
        result = request(hs, "POST", url, body, reader)
        if not isinstance(result["pos"], str) or not result["pos"]:
            raise AssertionError(f"{stage}: missing sliding sync position")
        rooms = result.get("rooms", {})
        rules = room_rules(result.get("extensions", {}).get("account_data", {}).get("global", []))
        if quiet:
            check(not rooms and not rules, f"after {stage}: sliding sync omitted unchanged room and rules")
            return result["pos"]

        verify_rules(f"{stage}, sliding", rules, muted)
        data = rooms[room]
        if pos is None:
            messages = [e["event_id"] for e in data["timeline"] if e["type"] == "m.room.message"]
            check(data.get("initial") is True and messages == [root, reply], "sliding sync starts with both messages")
        else:
            check(data.get("initial", False) is False and data.get("timeline", []) == [],
                  f"{stage}: no reset or new timeline events")
        top = counts(data)
        nested = counts(data["unread_notifications"])
        expected = (0, 0) if muted else (2, 0)
        check(top == nested == expected, f"{stage}: sliding totals {top} and {nested}, expected {expected}")
        return result["pos"]

    since = verify("warm cache", None, False)
    pos = sliding("warm cache", None, False)
    for stage, muted in (("mute", True), ("unmute", False)):
        if muted:
            request(hs, "PUT", rule, {"actions": []}, other)
        else:
            request(hs, "DELETE", rule, token=other)
        pos = sliding(stage, pos, muted)
        pos = sliding(stage, pos, muted, quiet=True)
        since = verify(stage + " incremental", since, muted)
        verify(stage + " full", None, muted)
        for view in (CLASSIC, THREADED):
            joined, rules, _ = sync(view, since)
            check(not joined and not rules, f"after {stage} with {view}: no repeated room or push rules")


if __name__ == "__main__":
    run_lab([], scenario)
