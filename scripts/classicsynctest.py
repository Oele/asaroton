#!/usr/bin/env python3
"""What a classic sync tells of a room, and when.

Ada waits in a sync while Bo sends private read receipts: nothing of them reaches her, and
her request lasts its timeout. Bo's own waiting sync has them at once, as Ada's has his
public one.

A first sync leaves nothing out between what it shows and now: Cy's server was cut off, and
its messages build on an old event of the room. They are in the timeline or come by paging
back from it, each once, and a receipt for the last event shown leaves nothing unread. A state
event that comes late like that is in the state, or in the timeline when it is not the room's
state.

A client whose filter hides messages is told when they change the unread counts of a room:
Bo's mention and Ada's own message do, a silent message and one more of her own do not, and
the wait goes on.

Ada comes into a room, for the first time or again: what she stored for it before, or while
she was away, comes with it, and so does what the others have read there and who is typing.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/classicsynctest.py [--keep]
"""
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from fedlab import check, run_lab, signed_event, wait_for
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
    # A receipt only goes forward: each is for a later message than the one before.
    said = [say(hs, b, room, f"line {n}") for n in range(27)]
    since = sync(hs, a)["next_batch"]
    his = sync(hs, b)["next_batch"]

    def many():
        for n in range(25):
            receipt(hs, b, room, said[n], "m.read.private")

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

    answer, took = waits(hs, b, sync(hs, b, his)["next_batch"], lambda: receipt(hs, b, room, said[25], "m.read.private"))
    his_own = content(answer)
    check(took < 4 and his_own and bo in his_own[0].get(said[25], {}).get("m.read.private", {}),
          f"Bo's own sync has his private receipt at once ({took:.1f} s, {his_own})")
    answer, took = waits(hs, a, after, lambda: receipt(hs, b, room, said[1]))
    public = content(answer)
    check(took < 4 and len(public) == 1 and list(public[0]) == [said[1]] and list(public[0][said[1]]) == ["m.read"],
          f"Ada's has his public one at once, and only that ({took:.1f} s, {public})")


def late_messages(hs, users, mock):
    print("-- a first sync after messages that came late")
    (_, a), (_, b) = users["ada"], users["bo"]
    levels = {"events": {"m.room.name": 0}}
    room = request(hs, "POST", API + "/createRoom",
                   {"preset": "public_chat", "room_version": "11", "power_level_content_override": levels}, b)["room_id"]
    request(hs, "POST", f"{API}/rooms/{quote(room)}/join", {}, a)
    cy = mock.join(hs.fed, room, "cy")
    state = request(hs, "GET", f"{API}/rooms/{quote(room)}/state", token=b)
    by_key = {(e["type"], e["state_key"]): e["event_id"] for e in state}
    auth = [by_key[key] for key in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", cy))]

    def from_cy(prev, depth, kind, content, **extra):
        event, pdu = signed_event(mock.name, mock.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": cy, "content": content, "auth_events": auth, "prev_events": [prev],
            "depth": depth, "origin_server_ts": int(time.time() * 1000), **extra})
        status, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                             {"origin": mock.name, "origin_server_ts": pdu["origin_server_ts"], "pdus": [pdu], "edus": []})
        if status != 200 or r.get("pdus", {}).get(event) != {}:
            raise AssertionError(f"Cy's event was not taken: {status} {r}")
        return event

    def newest():
        return request(hs, "GET", f"{API}/rooms/{quote(room)}/messages?dir=b&limit=1", token=b)["chunk"][0]["event_id"]

    def view(limit, token=a, **timeline):
        return joined(sync(hs, token, room={"timeline": {"limit": limit, **timeline}}), room)

    said = [say(hs, b, room, f"bo {n}") for n in range(30)]
    depth = request(hs, "GET", f"{API}/rooms/{quote(room)}/event/{quote(said[9])}", token=b).get("depth", 20)
    late, prev = [], said[9]
    for n in range(10):
        prev = from_cy(prev, depth + n + 1, "m.room.message", {"msgtype": "m.text", "body": f"cy {n}"})
        late.append(prev)
    check(wait_for(lambda: newest() == late[-1], 10), "Cy's ten messages are in")

    first = view(10)
    shown = [e["event_id"] for e in first["timeline"]["events"]]
    before, back = [], first["timeline"].get("prev_batch")
    while back:
        page = request(hs, "GET", f"{API}/rooms/{quote(room)}/messages?dir=b&limit=20&from={back}", token=a)
        before += [e["event_id"] for e in page["chunk"]]
        back = page.get("end")
    seen = before + shown
    names = {event: f"{who} {n}" for who, ids in (("bo", said), ("cy", late)) for n, event in enumerate(ids)}
    missing = [name for event, name in names.items() if seen.count(event) != 1]
    check(not missing, f"every message is shown or comes by paging back, once (not so: {missing})")
    check(shown == late, f"the timeline has the ten that came last ({[names.get(e) for e in shown]})")
    receipt(hs, a, room, shown[-1])
    unread = view(10)["unread_notifications"]["notification_count"]
    check(unread == 0, f"a receipt for the last of them leaves nothing unread ({unread})")

    # A name that came late, as Complement's TestSyncOmitsStateChangeOnFilteredEvents has it.
    fork = say(hs, b, room, "before the fork")
    last = [say(hs, b, room, f"after the fork {n}") for n in range(2)][-1]
    named = from_cy(fork, depth + 40, "m.room.name", {"name": "a late name"}, state_key="")
    check(wait_for(lambda: newest() == named, 10), "Cy's name for the room is in")
    request(hs, "PUT", f"{API}/rooms/{quote(room)}/send/hide.me/{uuid.uuid4().hex}", {}, b)

    def where(room, event):
        return [part for part in ("state", "timeline") if event in [e["event_id"] for e in room[part]["events"]]]

    small = view(1, not_types=["hide.me"])
    check(where(small, last) == ["timeline"] and where(small, named) == ["state"],
          f"the newest message is in the timeline, the late name in the state ({where(small, last)}, {where(small, named)})")
    check(where(view(10), named) == ["timeline"], f"with room for it, it is in the timeline ({where(view(10), named)})")

    fork = say(hs, b, room, "before another fork")
    say(hs, b, room, "after it")
    past = int(time.time() * 1000) - 60_000
    request(hs, "PUT", f"{API}/rooms/{quote(room)}/state/m.room.name/", {"name": "the name"}, b)
    refused = from_cy(fork, depth + 60, "m.room.name", {"name": "not the name"}, state_key="", origin_server_ts=past)
    check(wait_for(lambda: newest() == refused, 10), "another late name is in")
    small = view(1)
    name = [e["content"].get("name") for e in small["state"]["events"] if e["type"] == "m.room.name"]
    check(name == ["the name"] and where(small, refused) == ["timeline"],
          f"one that did not become the room's name is in the timeline ({name}, {where(small, refused)})")


def hidden_events(hs, users):
    for name, timeline in (("no timeline", {"limit": 0}), ("no messages", {"not_types": ["m.room.message"]})):
        print(f"-- counts for a client that wants {name}")
        (ada, a), (_, b) = users["ada"], users["bo"]
        room = new_room(hs, b, a)
        quiet = {"room": {"timeline": timeline}}
        since = sync(hs, a, presence={"types": []}, **quiet)["next_batch"]

        def told(what, wanted, during):
            nonlocal since
            answer, took = waits(hs, a, since, during, **quiet)
            since = answer["next_batch"]
            part = joined(answer, room)
            counts = part and tuple(part["unread_notifications"][key] for key in ("notification_count", "highlight_count"))
            shown = [e["type"] for e in part["timeline"]["events"]] if part else []
            check(counts == wanted and not shown and (took < 4) == (wanted is not None),
                  f"{what}: {counts}, expected {wanted} ({took:.1f} s, timeline {shown})")

        told("Bo's mention", (1, 1), lambda: say(hs, b, room, "Ada", **{"m.mentions": {"user_ids": [ada]}}))
        told("a notice of his", None, lambda: say(hs, b, room, "for the record", msgtype="m.notice"))
        told("her own message", (0, 0), lambda: say(hs, a, room, "yes?"))
        told("one more of hers", None, lambda: say(hs, a, room, "Bo?"))


def room_data(hs, users):
    print("-- what was stored for a room")
    (ada, a), (_, b) = users["ada"], users["bo"]
    room = new_room(hs, b)
    path = f"{API}/rooms/{quote(room)}"

    def store(kind, content):
        request(hs, "PUT", f"{API}/user/{quote(ada)}/rooms/{quote(room)}/account_data/{kind}", content, a)

    def comes_in(since):
        request(hs, "POST", path + "/join", {}, a)
        part = joined(sync(hs, a, since), room)
        return {e["type"]: e["content"] for e in part["account_data"]["events"]}

    request(hs, "POST", path + "/invite", {"user_id": ada}, b)
    store("test.note", {"text": "sounds nice"})
    since = sync(hs, a)["next_batch"]
    has = comes_in(since)
    check(has.get("test.note") == {"text": "sounds nice"}, f"what Ada stored while invited comes with the room ({has})")
    store("test.color", {"color": "blue"})
    since = sync(hs, a)["next_batch"]
    request(hs, "POST", path + "/leave", {}, a)
    since = sync(hs, a, since)["next_batch"]
    store("test.note", {"text": "was nice"})
    since = sync(hs, a, since)["next_batch"]
    has = comes_in(since)
    check(has.get("test.note") == {"text": "was nice"} and has.get("test.color") == {"color": "blue"},
          f"when she is back, all of it comes, with what she changed while away ({has})")
    since = sync(hs, a)["next_batch"]
    store("test.color", {"color": "red"})
    part = joined(sync(hs, a, since), room)
    changed = {e["type"]: e["content"] for e in part["account_data"]["events"]}
    check(changed == {"test.color": {"color": "red"}}, f"after that, only what changes ({changed})")


def there_already(hs, users):
    print("-- what the others have read, and who is typing")
    (_, a), (bo, b) = users["ada"], users["bo"]
    room = new_room(hs, b)
    path = f"{API}/rooms/{quote(room)}"
    said, later = say(hs, b, room, "welcome"), say(hs, b, room, "sit down")
    request(hs, "POST", f"{path}/receipt/m.read/{quote(said)}", {}, b)
    request(hs, "POST", f"{path}/receipt/m.read.private/{quote(later)}", {}, b)
    request(hs, "PUT", f"{path}/typing/{quote(bo)}", {"typing": True, "timeout": 30000}, b)

    def ephemeral(since):
        answer = sync(hs, a, since)
        part = joined(answer, room) or {"ephemeral": {"events": []}}
        return {e["type"]: e["content"] for e in part["ephemeral"]["events"]}, answer["next_batch"]

    for when in ("comes in", "is back"):
        since = sync(hs, a)["next_batch"]
        request(hs, "POST", path + "/join", {}, a)
        has, since = ephemeral(since)
        read = {event: {kind: list(by) for kind, by in kinds.items()} for event, kinds in has.get("m.receipt", {}).items()}
        check(read == {said: {"m.read": [bo]}}, f"Ada {when}: she is told what Bo has read, and not what he read in private ({read})")
        check(has.get("m.typing") == {"user_ids": [bo]}, f"and that he is typing ({has.get('m.typing')})")
        has, since = ephemeral(since)
        check(has == {}, f"once ({has})")
        request(hs, "POST", path + "/leave", {}, a)


def scenario(hs, peers):
    users = {name: hs.register(name) for name in ("ada", "bo")}
    private_receipts(hs, users)
    late_messages(hs, users, peers["mock"])
    hidden_events(hs, users)
    room_data(hs, users)
    there_already(hs, users)


if __name__ == "__main__":
    run_lab(["mock"], scenario)
