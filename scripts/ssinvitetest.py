#!/usr/bin/env python3
"""Regression test for invitations over sliding sync (tracker #19 and #21).

    scripts/ssinvitetest.py [URL]      (a server with open registration; without URL it starts its own)

While an invite is pending, a rename must reach the invitee once and idle requests must
wait. Accepting the invite gives the client a fresh room. Compare the history retrieved
from the join's prev_batch with the longer timeline returned upon subscription. Finally
check that an unnamed direct chat identifies the other participant.
"""
import json
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from functools import partial

from fedlab import serve_url

SYNC = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
TIMEOUT_MS = 2000


def request(hs, method, path, body=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(hs + path, data=None if body is None else json.dumps(body).encode(),
                                 method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            if r.status != 200:
                raise AssertionError(f"{method} {path}: HTTP {r.status}")
            return json.load(r)
    except urllib.error.HTTPError as e:
        sys.exit(f"{method} {path}: {e.code} {e.read().decode()[:300]}")


def require(ok, reason):
    if not ok:
        raise AssertionError(reason)


def event_id(event):
    value = event.get("event_id")
    require(isinstance(value, str) and value, "missing event ID")
    return value


def state_event(events, kind, key, sender):
    matches = [e for e in events if e["type"] == kind and e.get("state_key") == key]
    require(len(matches) == 1 and matches[0].get("sender") == sender,
            f"expected one {kind} for {key!r} from {sender}")
    return matches[0]


def messages(events):
    return [(event_id(e), e.get("sender"), e["content"].get("body"))
            for e in events if e["type"] == "m.room.message"]


def run(call):
    def register(name):
        user = call("POST", "/_matrix/client/v3/register",
                    {"username": f"{name}{secrets.token_hex(4)}", "password": secrets.token_urlsafe(16),
                     "auth": {"type": "m.login.dummy"}})
        return user["user_id"], user["access_token"]

    alice_id, alice = register("alice")
    bob_id, bob = register("bob")
    room = call("POST", "/_matrix/client/v3/createRoom", {"name": "before", "invite": [bob_id]}, alice)["room_id"]
    path = "/_matrix/client/v3/rooms/" + urllib.parse.quote(room, safe="")
    pos = None
    positions = set()

    def sync(label, *, subscribe=False, idle=False, fresh=False):
        nonlocal pos
        state = [["m.room.name", ""], ["m.room.create", ""]]
        body = {"conn_id": "probe", "lists": {"all": {"ranges": [[0, 19]], "required_state": state, "timeline_limit": 1}}}
        if subscribe:
            body["room_subscriptions"] = {room: {"timeline_limit": 20, "required_state": [["m.room.name", ""]]}}
        query = {"timeout": TIMEOUT_MS}
        if fresh:
            positions.clear()
        elif pos is not None:
            query["pos"] = pos
        started = time.monotonic()
        reply = call("POST", SYNC + "?" + urllib.parse.urlencode(query), body, bob)
        elapsed = time.monotonic() - started
        pos = reply.get("pos")
        require(isinstance(pos, str) and pos and pos not in positions, f"{label}: missing or repeated position")
        positions.add(pos)
        rooms = reply.get("rooms", {})
        if idle:
            require(not rooms and elapsed >= TIMEOUT_MS / 1000 * 0.8,
                    f"{label}: expected an empty long poll, got {list(rooms)} after {elapsed:.2f}s")
        print(f"ok   sync for {label} ({elapsed:.2f}s)")
        return rooms

    def invitation(name):
        pending = sync(f"invite named {name}").get(room, {})
        require("timeline" not in pending and "required_state" not in pending, "full room data before joining")
        stripped = pending.get("invite_state", [])
        invite = state_event(stripped, "m.room.member", bob_id, alice_id)
        require(invite["content"].get("membership") == "invite", "Bob's invite is missing")
        named = state_event(stripped, "m.room.name", "", alice_id)
        require(named["content"].get("name") == pending.get("name") == name, f"expected room name {name!r}")

    def send(txn, text):
        result = call("PUT", f"{path}/send/m.room.message/{txn}", {"msgtype": "m.text", "body": text}, alice)
        return event_id(result), alice_id, text

    invitation("before")
    sync("idle invite", idle=True)
    sync("still idle", idle=True)
    rename = call("PUT", f"{path}/state/m.room.name/", {"name": "after"}, alice)
    invitation("after")
    sync("idle after rename", idle=True)

    before = send("before", "said before the join")
    require(call("POST", f"{path}/join", {}, bob).get("room_id") == room, "joined the wrong room")
    joined = sync("accept invitation").get(room, {})
    prev = joined.get("prev_batch")
    require("invite_state" not in joined and joined.get("initial") is True and joined.get("limited") is True
            and isinstance(prev, str) and prev, "expected a fresh joined room with a history token")
    timeline = joined.get("timeline", [])
    require(len(timeline) == 1 and joined.get("num_live") == 1, "expected just the live join")
    join = state_event(timeline, "m.room.member", bob_id, bob_id)
    require(join["content"].get("membership") == "join", "expected Bob's join")
    state = joined.get("required_state", [])
    create = state_event(state, "m.room.create", "", alice_id)
    name = state_event(state, "m.room.name", "", alice_id)
    require(len(state) == 2 and event_id(name) == event_id(rename) and name["content"].get("name") == "after",
            "expected the create event and the latest room name")

    query = urllib.parse.urlencode({"dir": "b", "limit": 50, "from": prev})
    page = call("GET", f"{path}/messages?{query}", None, bob)
    chunk = page["chunk"]
    require(page.get("start") == prev and all(e.get("room_id") == room for e in chunk),
            "wrong starting point or room for the history page")
    require(messages(chunk) == [before], "history did not contain exactly Alice's pre-join message")
    print("ok   pre-join message from prev_batch")
    sync("idle after join", idle=True)

    # In this small room, the expanded timeline covers the entire page plus the join.
    opened = sync("expand history", subscribe=True).get(room, {})
    token = opened.get("prev_batch")
    require(opened.get("expanded_timeline") is True and opened.get("limited") is False
            and isinstance(token, str) and token and opened.get("num_live") == 0
            and not opened.get("initial") and not opened.get("required_state"), "unexpected expanded timeline flags")
    events = opened.get("timeline", [])
    ids = [event_id(e) for e in events]
    require(ids == [event_id(e) for e in reversed(chunk)] + [event_id(join)] and len(set(ids)) == len(ids)
            and len(ids) <= 20 and ids[0] == event_id(create), "expanded timeline disagrees with paginated history")
    state_event(events[:1], "m.room.create", "", alice_id)
    last = state_event(events[-1:], "m.room.member", bob_id, bob_id)
    require(last["content"].get("membership") == "join" and messages(events) == [before],
            "expected Alice's pre-join message and Bob's join")
    print("ok   expanded history matches pagination through the join")
    sync("idle after expansion", subscribe=True, idle=True)
    require(not sync("unsubscribe"), "dropping the subscription replayed the room")
    require(not sync("resubscribe", subscribe=True), "subscribing again replayed the room")

    after = send("after", "said after")
    update = sync("ordinary message", subscribe=True).get(room, {})
    live = update.get("timeline", [])
    require(after[0] not in ids and len(live) == 1 and messages(live) == [after] and update.get("num_live") == 1
            and not any(update.get(k) for k in ("initial", "limited", "expanded_timeline")),
            "expected just Alice's new message as an ordinary update")

    unnamed = call("POST", "/_matrix/client/v3/createRoom", {"invite": [bob_id], "is_direct": True}, alice)["room_id"]
    dm = urllib.parse.quote(unnamed, safe="")
    require(call("POST", f"/_matrix/client/v3/rooms/{dm}/join", {}, bob).get("room_id") == unnamed, "wrong DM")
    heroes = sync("direct chat", fresh=True).get(unnamed, {}).get("heroes", [])
    require(len(heroes) == 1 and heroes[0].get("user_id") == alice_id
            and heroes[0].get("displayname") == alice_id[1:].split(":", 1)[0]
            and not set(heroes[0]) - {"user_id", "displayname", "avatar_url"}, "expected Alice's profile as hero")
    print("all passed")


if __name__ == "__main__":
    run(partial(request, serve_url()))
