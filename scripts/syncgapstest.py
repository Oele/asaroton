#!/usr/bin/env python3
"""A sync that leaves messages out says so (tracker #493).

A client takes a timeline that is not `limited` for everything that happened since its last
sync: what is left out without that word is never seen. In a room with users of a mock server,
one of whom, Bob, Alice ignores:

  * sliding sync fills a timeline up to its limit past the messages of ignored users, and says
    `limited` when more than that is new;
  * an event whose predecessors this server does not have, and could not get, marks a gap. Classic
    and sliding sync tell of it also when that event itself is kept from the user, with a token to
    page back from;
  * of two gaps in one answer the timeline starts at the newest: it has none inside it;
  * someone who left before a gap came gets their last messages, and nothing about the gap.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/syncgapstest.py [--keep]
"""
import json
import re
import time
import urllib.parse
import uuid

from fedlab import check, run_lab, signed_event

API = "/_matrix/client/v3"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
FED = "/_matrix/federation"
q = urllib.parse.quote


def bodies(room):
    """What a timeline says, in short: the text of a message, the type of any other event."""
    timeline = room.get("timeline", [])
    events = timeline if isinstance(timeline, list) else timeline.get("events", [])
    return [e["content"].get("body", e["type"]) for e in events]


def told(room):
    """The same shape for both syncs: the timeline, whether it is limited, where to page back from."""
    timeline = room.get("timeline")
    where = timeline if isinstance(timeline, dict) else room
    return bodies(room), bool(where.get("limited")), where.get("prev_batch")


def run(hs, peers):
    far = peers["far"]
    alice, a = hs.register("alice")
    carol, c = hs.register("carol")

    def ask(token, method, path, body=None):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    room = ask(a, "POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]
    here = f"{API}/rooms/{q(room)}"
    bob, eve = far.join(hs.fed, room, "bob"), far.join(hs.fed, room, "eve")
    ask(c, "POST", f"{API}/join/{q(room)}", {})
    ask(a, "PUT", f"{API}/user/{q(alice)}/account_data/m.ignored_user_list", {"ignored_users": {bob: {}}})

    def state():
        return {(e["type"], e["state_key"]): e["event_id"] for e in ask(a, "GET", f"{here}/state")}

    # The mock server gives the room's state at every event that is missing here, and the event
    # itself, so that this server can accept what follows one, but never what came before it.
    lost, missing, single = {}, {}, {}

    def serve_state_ids(handler, m):
        ids = lost.get(urllib.parse.unquote(m.group(1)))
        handler.answer(200, {"pdu_ids": ids, "auth_chain_ids": ids}) if ids else handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})

    def serve_event(handler, m):
        event = single.get(urllib.parse.unquote(m.group(1)))
        handler.answer(200, {"origin": far.name, "origin_server_ts": 1, "pdus": [event]}) if event else handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})

    def serve_missing(handler, m, body):
        handler.answer(200, {"events": [missing[i] for i in body["latest_events"] if i in missing]})

    far.routes.append((re.compile(rf"{FED}/v1/state_ids/[^?]+\?event_id=(.+)"), serve_state_ids))
    far.routes.append((re.compile(rf"{FED}/v1/event/([^/?]+)"), serve_event))
    far.put_routes.append((re.compile(rf"{FED}/v1/get_missing_events/"), serve_missing))
    depth = [100]

    def say(body, token=c):
        ask(token, "PUT", f"{here}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body})

    def message(sender, body, prev):
        known = state()
        depth[0] += 1
        return signed_event(far.name, far.key, "ed25519:k1", {
            "type": "m.room.message", "room_id": room, "sender": sender, "content": {"msgtype": "m.text", "body": body},
            "auth_events": [known[("m.room.create", "")], known[("m.room.power_levels", "")], known[("m.room.member", sender)]],
            "prev_events": [prev], "depth": depth[0], "origin_server_ts": int(time.time() * 1000)})

    def push(sender, body, prev=None):
        """A message of a user of the mock server, after the newest event here or after `prev`."""
        event_id, event = message(sender, body, prev or ask(watcher, "GET", f"{here}/messages?dir=b&limit=1")["chunk"][0]["event_id"])
        if prev in fetched:
            missing[event_id] = fetched[prev]
        st, r = far.fed(hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}",
                        {"origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [event], "edus": []})
        assert st == 200 and r["pdus"].get(event_id) == {}, (st, r)

    fetched = {}

    def push_after_gap(sender, name):
        """What comes of an outage: a message is pushed, this server asks for what it misses
        before it, and gets the last of that only."""
        before, event = message(sender, f"{name} missing", "$" + (uuid.uuid4().hex * 2)[:43])
        single[before] = event
        lost[before] = list(state().values())
        event_id, event = message(sender, f"{name} fetched", before)
        fetched[event_id] = event
        push(sender, f"{name} pushed", event_id)

    # Someone who stays in the room and ignores nobody.
    _, watcher = hs.register("watcher")
    ask(watcher, "POST", f"{API}/join/{q(room)}", {})

    def classic(token, since=None, **room_filter):
        given = q(json.dumps({"room": room_filter}))
        r = ask(token, "GET", f"{API}/sync?timeout=0&filter={given}" + (f"&since={since}" if since else ""))
        rooms = r.get("rooms", {})
        return rooms.get("join", {}).get(room) or rooms.get("leave", {}).get(room), r["next_batch"]

    def sliding(token, pos=None, limit=5):
        r = ask(token, "POST", f"{SLIDING}?timeout=0" + (f"&pos={pos}" if pos else ""),
                {"conn_id": "gaps", "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": limit, "required_state": []}}})
        return r["rooms"].get(room), r["pos"]

    def back(token, start, limit=5):
        """What the user reads on paging back from there."""
        r = ask(token, "GET", f"{here}/messages?dir=b&limit={limit}&from={q(start)}")
        return [e["content"].get("body", e["type"]) for e in r["chunk"]]

    print("-- ignored users in sliding sync")
    say("before")
    _, pos = sliding(a)
    for n in (1, 2, 3):
        say(f"carol {n}")
    push(bob, "bob")
    for n in (4, 5, 6):
        say(f"carol {n}")
    news, pos = sliding(a, pos)
    events, limited, start = told(news)
    check(events == [f"carol {n}" for n in range(2, 7)] and limited,
          f"six new messages and one of an ignored user, five asked for: the newest five, limited ({events}, {limited})")
    check(bool(start) and back(a, start, 1) == ["carol 1"], f"paging back gives the sixth ({start})")
    say("carol 7")
    for n in range(7):
        push(bob, f"bob {n}")
    news, pos = sliding(a, pos)
    check(news is not None and told(news)[:2] == (["carol 7"], False),
          f"a message before seven of an ignored user comes ({news and told(news)})")
    push(bob, "bob alone")
    news, pos = sliding(a, pos)
    check(news is None, f"nothing new but from an ignored user: no answer about the room ({news and told(news)})")

    print("-- a gap whose event the user does not get")
    _, since = classic(a)
    _, since_c = classic(c, state={"types": []}, timeline={"types": ["m.room.name"]})
    push_after_gap(bob, "bob")
    for what, news in (("classic", classic(a, since)[0]), ("sliding", sliding(a, pos)[0]),
                       ("classic, by a filter,", classic(c, since_c, state={"types": []}, timeline={"types": ["m.room.name"]})[0])):
        check(news is not None and told(news)[:2] == ([], True), f"{what} sync tells of the gap ({news and told(news)})")
        start = news and told(news)[2]
        check(bool(start) and "carol 7" in back(a, start, 20), f"and where to page back from ({start})")

    print("-- two gaps in one answer")
    _, since = classic(a)
    _, pos = sliding(a)
    push_after_gap(eve, "one")
    say("between")
    push_after_gap(eve, "two")
    say("last")
    for what, news in (("classic", classic(a, since)[0]), ("sliding", sliding(a, pos)[0])):
        events, limited, start = told(news)
        check(events == ["two fetched", "two pushed", "last"] and limited, f"{what} sync starts at the newest gap ({events}, {limited})")
        check(bool(start) and back(a, start, 2) == ["between", "one pushed"], f"paging back gives the older ones ({start})")

    print("-- a gap after the user left")
    _, since = classic(c)
    _, pos = sliding(c)
    say("carol says goodbye")
    ask(c, "POST", f"{here}/leave", {})
    push_after_gap(eve, "three")
    for what, news in (("classic", classic(c, since)[0]), ("sliding", sliding(c, pos)[0])):
        check(news is not None and told(news)[:2] == (["carol says goodbye", "m.room.member"], False),
              f"{what} sync has everything up to the leave ({news and told(news)})")


if __name__ == "__main__":
    run_lab(["far"], run)
