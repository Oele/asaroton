#!/usr/bin/env python3
"""Compare cached and fresh room mentions when a sender's power level changes.

Bo mentions the room on the main timeline and in a thread. Dee grants
and then revokes Bo's permission to notify the room. Only Ada syncs
before the grant. Cy first syncs after the grant and Eve after the revoke.

Usage: scripts/powerreadtest.py [--keep]
"""
import uuid
from urllib.parse import quote, urlencode

from fedlab import check, run_lab, wait_for
from ownsendreadtest import CLASSIC, counts, request
from redactreadtest import verify_counts


def scenario(hs, peers):
    _, owner = hs.register("dee")
    bo, writer = hs.register("bo")
    _, ada = hs.register("ada")
    _, cy = hs.register("cy")
    _, eve = hs.register("eve")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom",
                   {"preset": "public_chat", "room_version": "11"}, owner)["room_id"]
    path = api + "/rooms/" + quote(room, safe="")
    for token in (writer, ada, cy, eve):
        request(hs, "POST", path + "/join", {}, token)

    power = path + "/state/m.room.power_levels/"
    original = request(hs, "GET", power, token=owner)
    threshold = original.get("notifications", {}).get("room", 50)
    check(bo not in original["users"] and original.get("users_default", 0) < threshold,
          "Bo starts below the room notification threshold")
    granted = {**original, "users": {**original["users"], bo: threshold}}
    start = request(hs, "GET", CLASSIC, token=ada)["next_batch"]

    def send(text, **extra):
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        body = {"msgtype": "m.text", "body": text, "m.mentions": {"room": True}, **extra}
        return request(hs, "PUT", url, body, writer)["event_id"]

    root = send("root")
    reply = send("reply", **{"m.relates_to": {"rel_type": "m.thread", "event_id": root,
                                               "is_falling_back": True, "m.in_reply_to": {"event_id": root}}})

    def verify(stage, token, latest, highlighted, since=None):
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
        if since is not None and latest != reply:
            events = data["timeline"]["events"]
            check([e["type"] for e in events] == ["m.room.power_levels"]
                  and events[0]["content"] == (granted if highlighted else original),
                  f"{stage}: only Bo's power level changed")
        total = counts(data["unread_notifications"])
        expected = (2, 2 * highlighted)
        check(total == expected, f"{stage}: first classic total {total}, expected {expected}")
        split = (1, int(highlighted))
        verify_counts(hs, token, room, latest, stage, split, {root: split})
        return result["next_batch"]

    before = verify("Ada before grant", ada, reply, False, start)
    grant = request(hs, "PUT", power, granted, owner)["event_id"]
    verify("Ada cached after grant", ada, grant, True, before)
    after = verify("Cy fresh after grant", cy, grant, True)
    revoke = request(hs, "PUT", power, original, owner)["event_id"]
    verify("Cy cached after revoke", cy, revoke, False, after)
    verify("Eve fresh after revoke", eve, revoke, False)


if __name__ == "__main__":
    run_lab([], scenario)
