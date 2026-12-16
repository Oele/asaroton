#!/usr/bin/env python3
"""Compare cached and fresh unread counts when a fourth user joins and leaves.

Ada and Cy mute messages in rooms with at most three members. Only Ada
syncs before Dee joins. Changing no messages or receipts, repeat the same
rule to force fresh counts for comparison and to warm Ada before Dee leaves.

Usage: scripts/membercountreadtest.py [--keep]
"""
import uuid
from urllib.parse import quote, urlencode

from fedlab import check, run_lab, wait_for
from ownsendreadtest import CLASSIC, counts, request
from redactreadtest import verify_counts


def scenario(hs, peers):
    _, writer = hs.register("bo")
    _, ada = hs.register("ada")
    _, cy = hs.register("cy")
    dee, newcomer = hs.register("dee")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, writer)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")

    def mute(token):
        request(hs, "PUT", api + "/pushrules/global/override/mute-small", {
            "conditions": [{"kind": "room_member_count", "is": "<=3"},
                           {"kind": "event_match", "key": "type", "pattern": "m.room.message"}],
            "actions": [],
        }, token)

    for token in (ada, cy):
        request(hs, "POST", path + "/join", {}, token)
        mute(token)

    def send(text, **extra):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        return request(hs, "PUT", url, {"msgtype": "m.text", "body": text, **extra}, writer)["event_id"]

    root = send("root")
    reply = send("reply", **{"m.relates_to": {"rel_type": "m.thread", "event_id": root,
                                               "is_falling_back": True, "m.in_reply_to": {"event_id": root}}})

    def verify(stage, token, latest, members, since=None, *, fresh=True):
        url = CLASSIC if since is None else CLASSIC + "&" + urlencode({"since": since})
        data = result = None

        def caught_up():
            nonlocal data, result
            result = request(hs, "GET", url, token=token)
            data = result["rooms"].get("join", {}).get(room, {})
            events = data.get("timeline", {}).get("events", [])
            return events and events[-1]["event_id"] == latest

        if not wait_for(caught_up, 10):
            raise AssertionError(f"{stage}: sync never reached {latest}")
        rules = [r for e in result["account_data"]["events"] if e["type"] == "m.push_rules"
                 for r in e["content"]["global"]["override"] if r["rule_id"] == "mute-small"]
        check([r["enabled"] for r in rules] == ([True] if fresh else [])
              and data["summary"]["m.joined_member_count"] == members,
              f"{stage}: {members} members and {'refreshed' if fresh else 'unchanged'} mute rule")
        n = int(members > 3)
        total = counts(data["unread_notifications"])
        check(total == (2 * n, 0), f"{stage}: first classic total {total}, expected {(2 * n, 0)}")
        verify_counts(hs, token, room, latest, stage, (n, 0), {root: (1, 0)} if n else {})
        return result["next_batch"]

    def change(membership):
        request(hs, "POST", path + "/" + membership, {}, newcomer)
        url = path + "/state/m.room.member/" + quote(dee, safe="") + "?format=event"
        event = request(hs, "GET", url, token=ada)
        check(event["content"]["membership"] == membership, f"Dee's membership is {membership}")
        return event["event_id"]

    before = verify("Ada before join", ada, reply, 3)
    joined = change("join")
    verify("Ada cached after join", ada, joined, 4, before, fresh=False)
    control = verify("Cy fresh after join", cy, joined, 4)
    mute(ada)
    after = verify("Ada rescanned after join", ada, joined, 4, before)
    left = change("leave")
    verify("Ada cached after leave", ada, left, 3, after, fresh=False)
    mute(cy)
    verify("Cy rescanned after leave", cy, left, 3, control)


if __name__ == "__main__":
    run_lab([], scenario)
