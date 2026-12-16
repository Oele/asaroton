#!/usr/bin/env python3
"""Compare cached and fresh thread counts when a display name starts or stops matching.

Ada mutes messages containing her display name. Bo sends an unread reply
with her future name. After each profile edit, save the identical rule
again to force a fresh count without changing the read position.

Usage: scripts/displaynamereadtest.py [--keep]
"""
import uuid
from urllib.parse import quote, urlencode

from fedlab import check, run_lab, wait_for
from ownsendreadtest import CLASSIC, SLIDING, THREADED, counts, request, snapshot


def scenario(hs, peers):
    ada, reader = hs.register("ada")
    _, writer = hs.register("bo")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")
    request(hs, "POST", path + "/join", {}, reader)

    def mute():
        request(hs, "PUT", api + "/pushrules/global/override/mute-name", {
            "conditions": [{"kind": "contains_display_name"}], "actions": [],
        }, reader)

    def send(text, **extra):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": text, **extra}, writer)["event_id"]

    mute()
    root = send("root")
    # Keep the room-wide read position fixed across both membership events.
    request(hs, "POST", path + "/receipt/m.read/" + quote(root, safe=""), {}, reader)
    reply = send("Hello Augusta", **{"m.relates_to": {
        "rel_type": "m.thread", "event_id": root, "is_falling_back": True, "m.in_reply_to": {"event_id": root},
    }})

    def verify(stage, latest, unread, since=None, *, fresh=True):
        url = CLASSIC if since is None else CLASSIC + "&" + urlencode({"since": since})
        data = result = None

        def caught_up():
            nonlocal data, result
            result = request(hs, "GET", url, token=reader)
            data = result["rooms"].get("join", {}).get(room, {})
            events = data.get("timeline", {}).get("events", [])
            return events and events[-1]["event_id"] == latest

        if not wait_for(caught_up, 10):
            raise AssertionError(f"{stage}: sync never reached {latest}")
        rules = [r for e in result["account_data"]["events"] if e["type"] == "m.push_rules"
                 for r in e["content"]["global"]["override"] if r["rule_id"] == "mute-name"]
        check([r["enabled"] for r in rules] == ([True] if fresh else []),
              f"{stage}: {'refreshed' if fresh else 'unchanged'} mute rule")
        expected = (unread, 0)
        total = counts(data["unread_notifications"])
        check(total == expected, f"{stage}: first classic total {total}, expected {expected}")
        split = request(hs, "GET", THREADED, token=reader)["rooms"]["join"][room]
        main = counts(split["unread_notifications"])
        threads = {k: counts(v) for k, v in split.get("unread_thread_notifications", {}).items()}
        by_root = {root: expected} if unread else {}
        check(main == (0, 0) and threads == by_root,
              f"{stage}: main {main}, threads {threads}, expected (0, 0) and {by_root}")
        sliding = snapshot(hs, reader, room, latest, SLIDING)
        top, nested = counts(sliding), counts(sliding["unread_notifications"])
        check(top == nested == expected, f"{stage}: sliding totals {top} and {nested}, expected {expected}")
        return result["next_batch"]

    since = verify("before rename", reply, 1)
    profile = api + "/profile/" + quote(ada, safe="") + "/displayname"
    for name, unread in (("Augusta", 0), ("Lovelace", 1)):
        request(hs, "PUT", profile, {"displayname": name}, reader)
        url = path + "/state/m.room.member/" + quote(ada, safe="") + "?format=event"
        event = request(hs, "GET", url, token=reader)
        check(event["content"]["membership"] == "join" and event["content"]["displayname"] == name,
              f"Ada is still joined as {name}")
        verify(f"{name} cached", event["event_id"], unread, since, fresh=False)
        mute()
        since = verify(f"{name} rescanned", event["event_id"], unread, since)


if __name__ == "__main__":
    run_lab([], scenario)
