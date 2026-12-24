#!/usr/bin/env python3
"""The filter of a classic /sync, part by part.

A filter says for each part of the answer which events a client wants: by type, sender and room, and
by whether they have a `url`. Asaroton applied it to the timeline, by type to the state, and
otherwise left it out without saying so.

  * `account_data`, `room.account_data`, `room.ephemeral` (receipts and typing) and `presence` obey
    their `types`, `not_types`, `senders` and `not_senders`; a `*` counts anywhere in a type;
  * `rooms` and `not_rooms` inside a part keep only that part of a room out;
  * `contains_url` and `senders` for timeline and state, also for members that are loaded lazily;
  * `event_format: federation` gives events as they are signed, in rooms of version 1, 11 and 12;
  * a sync that waits is not woken by what its filter keeps out, and unread counts stay right;
  * without a filter everything comes; a filter stored on the server works like one in the query;
  * a waiting sync hears a knock from the user's other session at once.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/syncfiltertest.py [--keep]     (--keep leaves the work directory and database)
"""
import json
import threading
import time
import urllib.parse

from fedlab import check, run_lab

API = "/_matrix/client/v3"
q = lambda s: urllib.parse.quote(s, safe="")


def scenario(hs, _peers):
    ann, a = hs.register("ann")
    bob, b = hs.register("bob")
    cas, c = hs.register("cas")
    count = iter(range(1000))

    def ok(method, path, body, token):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def sync(filter=None, since=None, timeout=0, token=a, **more):
        args = {"timeout": timeout, **more}
        if filter is not None:
            args["filter"] = filter if isinstance(filter, str) else json.dumps(filter)
        if since:
            args["since"] = since
        return ok("GET", "/sync?" + urllib.parse.urlencode(args), None, token)

    def waits(filter, since, act, token=a):
        """How long a sync with this filter waits when `act` happens after half a second, and its answer."""
        out = []
        started = time.time()
        thread = threading.Thread(target=lambda: out.extend((sync(filter, since, 3000, token), time.time() - started)))
        thread.start()
        time.sleep(0.5)
        act()
        thread.join()
        return out[1], out[0]

    def send(room, token, content, kind="m.room.message"):
        return ok("PUT", f"/rooms/{q(room)}/send/{kind}/{next(count)}", content, token)["event_id"]

    types = lambda events: sorted(e["type"] for e in events)
    of = lambda answer, room, part: answer["rooms"].get("join", {}).get(room, {}).get(part, {}).get("events", [])
    bodies = lambda events: [e["content"].get("body") for e in events if e["type"] == "m.room.message"]

    rooms = [ok("POST", "/createRoom", {"preset": "public_chat", "room_version": v, "name": f"Version {v}"}, b)["room_id"] for v in ("11", "1", "12")]
    one, two, three = rooms
    for room in rooms:
        ok("POST", f"/join/{q(room)}", {}, a)
        ok("POST", f"/join/{q(room)}", {}, c)
    data = lambda kind, content, room=None: ok("PUT", f"/user/{q(ann)}" + (f"/rooms/{q(room)}" if room else "") + f"/account_data/{kind}", content, a)
    data("org.test.one", {"n": 1})
    data("org.test.two", {"n": 2, "url": "mxc://x/y"})
    for room in (one, two):
        data("org.room.one", {"n": 1}, room)
        data("org.room.two", {"n": 2}, room)

    print("-- account data")
    everything = set(types(sync()["account_data"]["events"]))
    check(everything >= {"m.push_rules", "org.test.one", "org.test.two"}, f"without a filter all of it comes ({sorted(everything)})")
    for what, filter, expected in (
        ("one type", {"types": ["org.test.one"]}, ["org.test.one"]),
        ("a wildcard", {"types": ["org.test.*"]}, ["org.test.one", "org.test.two"]),
        ("a wildcard in the middle", {"types": ["org.*.two"]}, ["org.test.two"]),
        ("not_types, which wins", {"types": ["org.test.*"], "not_types": ["*one"]}, ["org.test.two"]),
        ("no types", {"types": []}, []),
    ):
        got = types(sync({"account_data": filter})["account_data"]["events"])
        check(got == expected, f"{what} ({got})")
    got = sync({"room": {"account_data": {"types": ["org.room.one"]}}})
    check([types(of(got, r, "account_data")) for r in (one, two)] == [["org.room.one"]] * 2 and "org.test.one" in types(got["account_data"]["events"]), f"of rooms, by type, which leaves the rest alone ({types(of(got, one, 'account_data'))})")
    got = sync({"room": {"account_data": {"not_rooms": [one]}}})
    check(of(got, one, "account_data") == [] and len(of(got, two, "account_data")) == 2 and of(got, one, "timeline"), "of rooms, not for one of them, which still has its timeline")

    print("-- receipts and typing")
    last = send(one, b, {"msgtype": "m.text", "body": "read this"})
    for user, token in ((bob, b), (cas, c)):
        ok("POST", f"/rooms/{q(one)}/receipt/m.read/{q(last)}", {}, token)
        ok("PUT", f"/rooms/{q(one)}/typing/{q(user)}", {"typing": True, "timeout": 60000}, token)
    def about(filter):
        found = {}
        for e in of(sync({"room": {"ephemeral": filter}}), one, "ephemeral"):
            users = e["content"].get("user_ids") or [u for kinds in e["content"].values() for users in kinds.values() for u in users]
            found[e["type"]] = sorted(users)
        return found
    both = sorted([bob, cas])
    for what, filter, expected in (
        ("nothing asked", {}, {"m.receipt": both, "m.typing": both}),
        ("typing alone", {"types": ["m.typing"]}, {"m.typing": both}),
        ("no typing", {"not_types": ["m.typing"]}, {"m.receipt": both}),
        ("not of one user", {"not_senders": [cas]}, {"m.receipt": [bob], "m.typing": [bob]}),
        ("of one user", {"senders": [cas]}, {"m.receipt": [cas], "m.typing": [cas]}),
        ("not in this room", {"not_rooms": [one]}, {}),
        ("none", {"types": []}, {}),
    ):
        got = about(filter)
        check(got == expected, f"{what} ({got})")

    print("-- presence")
    for token in (b, c):
        sync(token=token, set_presence="online")
    who = lambda filter: sorted(e["sender"] for e in sync({"presence": filter})["presence"]["events"] if e["sender"] != ann)
    for what, filter, expected in (("nothing asked", {}, both), ("not of one user", {"not_senders": [cas]}, [bob]), ("of one user", {"senders": [cas]}, [cas]), ("not_types", {"not_types": ["m.*"]}, [])):
        got = who(filter)
        check(got == expected, f"{what} ({got})")

    print("-- timeline and state")
    send(one, b, {"msgtype": "m.image", "body": "picture", "url": "mxc://x/y"})
    send(one, c, {"msgtype": "m.text", "body": "words"})
    got = lambda part, filter: of(sync({"room": {part: filter}}), one, part)
    check(bodies(got("timeline", {"contains_url": True})) == ["picture"], "only events with a url")
    found = bodies(got("timeline", {"contains_url": False}))
    check("words" in found and "picture" not in found, f"only events without ({found})")
    check(got("timeline", {"not_rooms": [one]}) == [] and got("timeline", {"rooms": [two]}) == [], "a room without its timeline")
    state = {"room": {"timeline": {"not_rooms": [one]}}}
    check("m.room.create" in types(of(sync(state), one, "state")), "which still has its state")
    state = got("state", {"senders": [bob], "types": ["m.room.*"]})
    check(state and {e["sender"] for e in state} == {bob}, f"state by its sender ({len(state)} events)")
    check(got("state", {"rooms": [two]}) == [] and got("state", {"contains_url": True}) == [], "state not of this room, and state with a url")
    lazy = {"room": {"state": {"lazy_load_members": True, "not_senders": [cas]}, "timeline": {"limit": 1}}}
    members = [e["state_key"] for e in of(sync(lazy), one, "state") if e["type"] == "m.room.member"]
    check(cas not in members, f"a member that is loaded lazily obeys it as well ({members})")
    st, r = hs.req("GET", f"{API}/rooms/{q(one)}/messages?dir=b&limit=50&filter={q(json.dumps({'contains_url': True}))}", None, a)
    check(bodies(r["chunk"]) == ["picture"], f"/messages by url as before ({bodies(r['chunk'])})")
    st, r = hs.req("GET", f"{API}/rooms/{q(one)}/messages?dir=b&limit=50&filter={q(json.dumps({'not_rooms': [one]}))}", None, a)
    check(st == 200 and r["chunk"] == [], f"and by room ({len(r['chunk'])})")

    print("-- the format of the federation API")
    signed = {"auth_events", "prev_events", "depth", "hashes", "signatures"}
    kept = ok("POST", f"/user/{q(ann)}/filter", {"event_format": "federation", "room": {"timeline": {"limit": 1}}}, a)["filter_id"]
    for room, version in zip(rooms, ("11", "1", "12")):
        event_id = send(room, a, {"msgtype": "m.text", "body": "Test message"})
        whole, plain = sync(kept), sync({"room": {"timeline": {"limit": 1}}})
        event, usual = of(whole, room, "timeline")[0], of(plain, room, "timeline")[0]
        check(signed <= set(event) and event["event_id"] == event_id and event["content"]["body"] == "Test message" and event["type"] == "m.room.message" and event["sender"] == ann,
              f"version {version}: the timeline ({sorted(event)})")
        check(all(signed <= set(e) and e["event_id"] for e in of(whole, room, "state")) and of(whole, room, "state"), f"and the state ({len(of(whole, room, 'state'))} events)")
        check(event["unsigned"].get("transaction_id") == usual["unsigned"].get("transaction_id") != None, f"with the transaction ID ({event['unsigned']})")
        check(not signed & set(usual) and not signed & {k for e in of(plain, room, "state") for k in e}, "none of which is in the usual format")
    ok("PUT", f"/rooms/{q(one)}/redact/{q(last)}/{next(count)}", {"reason": "typo"}, b)
    event = of(sync(kept), one, "timeline")[0]
    check("redacts" not in event and event["content"] == {"redacts": last, "reason": "typo"}, f"a redaction as version 11 has it, without what is added for clients ({event['content']})")

    print("-- waiting")
    quiet = {"account_data": {"types": []}, "presence": {"types": []}, "room": {"account_data": {"types": []}, "ephemeral": {"types": []}, "timeline": {"not_types": ["org.quiet"]}}}
    settle = lambda filter, token=a: sync(filter, sync(filter, token=token)["next_batch"], token=token)["next_batch"]
    for what, act in (
        ("account data", lambda: data("org.test.one", {"n": 5})),
        ("a room's account data", lambda: data("org.room.one", {"n": 5}, one)),
        ("typing", lambda: ok("PUT", f"/rooms/{q(one)}/typing/{q(bob)}", {"typing": False}, b)),
        ("an event of a type that is kept out", lambda: send(one, b, {"n": 1}, "org.quiet")),
    ):
        took, answer = waits(quiet, settle(quiet), act)
        check(took > 2.5 and of(answer, one, "timeline") == [] and answer["account_data"]["events"] == [], f"{what} does not wake it ({took:.1f} s)")
    before = settle(quiet)
    took, answer = waits(quiet, before, lambda: send(one, b, {"msgtype": "m.text", "body": "wake up"}))
    unread = answer["rooms"]["join"][one]["unread_notifications"]["notification_count"]
    check(took < 2.5 and bodies(of(answer, one, "timeline")) == ["wake up"], f"a message does ({took:.1f} s)")
    ok("POST", f"/rooms/{q(one)}/receipt/m.read/{q(of(answer, one, 'timeline')[0]['event_id'])}", {}, a)
    after = sync(quiet, answer["next_batch"])["rooms"].get("join", {}).get(one, {})
    check(unread > 0 and after.get("unread_notifications", {}).get("notification_count") == 0, f"reading it on another device resets the count, though receipts are kept out ({unread}, {after.get('unread_notifications')})")

    print("-- a knock")
    knocked = ok("POST", "/createRoom", {"preset": "private_chat", "room_version": "11", "initial_state": [{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]}, b)["room_id"]
    took, answer = waits(None, settle(None, c), lambda: ok("POST", f"/knock/{q(knocked)}", {}, c), c)
    check(took < 2.5 and knocked in answer["rooms"].get("knock", {}), f"reaches a waiting sync of the user at once ({took:.1f} s)")


if __name__ == "__main__":
    run_lab([], scenario)
