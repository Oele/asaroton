#!/usr/bin/env python3
"""What a classic sync tells of a room, and when.

Ada waits in a sync while Bo sends private read receipts: nothing of them reaches her, and
her request lasts its timeout. Bo's own waiting sync has them at once, as Ada's has his
public one.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/classicsynctest.py [--keep]
"""
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from fedlab import check, run_lab
from ownsendreadtest import request

API = "/_matrix/client/v3"


def sync(hs, token, since=None, timeout=0, **filters):
    path = f"{API}/sync?timeout={timeout}&filter={quote(json.dumps(filters))}"
    return request(hs, "GET", path + (f"&since={since}" if since else ""), token=token)


def joined(answer, room):
    return answer.get("rooms", {}).get("join", {}).get(room)


def new_room(hs, token, *others):
    room = request(hs, "POST", API + "/createRoom", {"preset": "public_chat"}, token)["room_id"]
    for other in others:
        request(hs, "POST", f"{API}/rooms/{quote(room)}/join", {}, other)
    return room


def say(hs, token, room, body, **extra):
    path = f"{API}/rooms/{quote(room)}/send/m.room.message/{uuid.uuid4().hex}"
    return request(hs, "PUT", path, {"msgtype": "m.text", "body": body, **extra}, token)["event_id"]


def receipt(hs, token, room, event, kind="m.read"):
    request(hs, "POST", f"{API}/rooms/{quote(room)}/receipt/{kind}/{quote(event)}", {}, token)


def waits(hs, token, since, during, **filters):
    """What a sync of at most five seconds answers and after how long, with `during` meanwhile."""
    with ThreadPoolExecutor(max_workers=1) as pool:
        began = time.monotonic()
        answer = pool.submit(sync, hs, token, since, 5000, presence={"types": []}, **filters)
        time.sleep(0.5)
        during()
        answer = answer.result()
    return answer, time.monotonic() - began


def private_receipts(hs, users):
    print("-- private read receipts of others")
    (_, a), (bo, b) = users["ada"], users["bo"]
    room = new_room(hs, b, a)
    said = [say(hs, b, room, f"line {n}") for n in range(2)]
    since = sync(hs, a)["next_batch"]
    his = sync(hs, b)["next_batch"]

    def many():
        for n in range(25):
            receipt(hs, b, room, said[n % 2], "m.read.private")

    answer, took = waits(hs, a, since, many)
    after = answer["next_batch"]
    check(joined(answer, room) is None, f"Bo's private receipts put nothing in Ada's sync ({joined(answer, room)})")
    check(took > 4.5, f"and her request lasts its timeout ({took:.1f} s of 5)")
    # A new session has no trace of them either.
    first = [e for e in joined(sync(hs, a), room)["ephemeral"]["events"] if e["type"] == "m.receipt"]
    check(first == [], f"nor does a first sync have a receipt event for them ({first})")

    def content(answer):
        events = (joined(answer, room) or {}).get("ephemeral", {}).get("events", [])
        return [e["content"] for e in events if e["type"] == "m.receipt"]

    answer, took = waits(hs, b, sync(hs, b, his)["next_batch"], lambda: receipt(hs, b, room, said[0], "m.read.private"))
    his_own = content(answer)
    check(took < 4 and his_own and bo in his_own[0].get(said[0], {}).get("m.read.private", {}),
          f"Bo's own sync has his private receipt at once ({took:.1f} s, {his_own})")
    answer, took = waits(hs, a, after, lambda: receipt(hs, b, room, said[1]))
    public = content(answer)
    check(took < 4 and len(public) == 1 and list(public[0]) == [said[1]] and list(public[0][said[1]]) == ["m.read"],
          f"Ada's has his public one at once, and only that ({took:.1f} s, {public})")


def scenario(hs, peers):
    users = {name: hs.register(name) for name in ("ada", "bo")}
    private_receipts(hs, users)


if __name__ == "__main__":
    run_lab([], scenario)
