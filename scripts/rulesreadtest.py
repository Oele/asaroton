#!/usr/bin/env python3
"""Check classic sync counts when a push rule mutes and unmutes an idle room.

Ada has one unread message in the main timeline and one in a thread. Changing
only her room push rule should update both counts in the same response as
m.push_rules, without waiting for another message or a receipt.

Usage: scripts/rulesreadtest.py [--keep]
"""
import urllib.parse
import uuid

from fedlab import check, run_lab
from ownsendreadtest import CLASSIC, THREADED, counts, request, snapshot


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    _, writer = hs.register("bo")
    api = "/_matrix/client/v3"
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

    def sync(view, since):
        url = view if since is None else view + "&" + urllib.parse.urlencode({"since": since})
        result = request(hs, "GET", url, token=reader)
        rules = [e["content"]["global"].get("room", []) for e in result["account_data"]["events"]
                 if e["type"] == "m.push_rules"]
        return result["rooms"].get("join", {}), rules, result["next_batch"]

    def verify(stage, since, muted):
        for view in (CLASSIC, THREADED):
            threaded = view == THREADED
            label = f"{stage}, {'threaded' if threaded else 'combined'}"
            joined, rules, token = sync(view, since)
            if not threaded:
                next_batch = token
            ids = [r["rule_id"] for group in rules for r in group]
            check(len(rules) == 1 and ids == ([room] if muted else []),
                  f"{label}: {len(rules)} m.push_rules events, room rules {ids}")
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

    since = verify("warm cache", None, False)
    for stage, muted in (("mute", True), ("unmute", False)):
        if muted:
            request(hs, "PUT", rule, {"actions": []}, reader)
        else:
            request(hs, "DELETE", rule, token=reader)
        since = verify(stage + " incremental", since, muted)
        verify(stage + " full", None, muted)
        for view in (CLASSIC, THREADED):
            joined, rules, _ = sync(view, since)
            check(not joined and not rules, f"after {stage} with {view}: no repeated room or push rules")


if __name__ == "__main__":
    run_lab([], scenario)
