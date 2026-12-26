#!/usr/bin/env python3
"""Who came and went during a gap is told to the clients that are here (tracker #551).

A server that missed part of a room asks another one for the state at the point where it goes on.
The events of that state come in before the event that makes them current, and a client can sync in
between. On a throwaway server, with a mock server whose state arrives in two parts:

  * dora, whose devices alice's client keeps, left and came back in the gap; emil came; fred left.
    Alice's client is told to fetch the keys of the first two and to forget those of fred, by
    classic sync, by sliding sync and by `/keys/changes`;
  * carol of this server was kicked in the gap: both syncs tell her client that she is out, without
    what was said after that;
  * the order in which the members came is still that of the room.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/gapmemberstest.py
"""
import re, time, urllib.parse, uuid

from fedlab import check, run_lab, signed_event

API = "/_matrix/client/v3"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
FED = "/_matrix/federation"
q = lambda s: urllib.parse.quote(s, safe="")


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
    ask(c, "POST", f"{API}/join/{q(room)}", {})
    bob, dora, fred = (far.join(hs.fed, room, name) for name in ("bob", "dora", "fred"))
    emil = f"@emil:{far.name}"
    power = ask(a, "GET", f"{here}/state/m.room.power_levels")
    power["users"][bob] = 90
    ask(a, "PUT", f"{here}/state/m.room.power_levels", power)

    def state():
        return {(e["type"], e["state_key"]): e["event_id"] for e in ask(a, "GET", f"{here}/state")}

    def order():
        return [e["state_key"] for e in ask(a, "GET", f"{here}/members")["chunk"]]

    # The room as the other server has it, further than it is known here.
    there, events, depth, started = state(), {}, [100], int(time.time() * 1000)

    def event(sender, kind, content, prev, **more):
        depth[0] += 1
        auth = [there[key] for key in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", sender)) if key in there]
        if kind == "m.room.member" and content["membership"] == "join":
            auth.append(there[("m.room.join_rules", "")])
        if kind == "m.room.member" and more["state_key"] != sender:
            auth.append(there[("m.room.member", more["state_key"])])
        event_id, ev = signed_event(far.name, far.key, "ed25519:k1", {
            "type": kind, "room_id": room, "sender": sender, "content": content, "auth_events": auth,
            "prev_events": [prev], "depth": depth[0], "origin_server_ts": started + depth[0], **more})
        if "state_key" in more:
            there[(kind, more["state_key"])] = event_id
        events[event_id] = ev
        return event_id

    last = ask(a, "GET", f"{here}/messages?dir=b&limit=1")["chunk"][0]["event_id"]
    for sender, user, kind in ((dora, dora, "leave"), (dora, dora, "join"), (emil, emil, "join"), (fred, fred, "leave"), (bob, carol, "leave")):
        last = event(sender, "m.room.member", {"membership": kind}, last, state_key=user)
    last = event(bob, "m.room.topic", {"topic": "after the gap"}, last, state_key="")
    unseen = event(bob, "m.room.message", {"msgtype": "m.text", "body": "in the gap"}, last)
    fetched = event(bob, "m.room.message", {"msgtype": "m.text", "body": "after the gap"}, unseen)
    pushed = event(bob, "m.room.message", {"msgtype": "m.text", "body": "after the gap"}, fetched)
    # At first the answers stop halfway: the state is not complete, and what did come is kept.
    silent = ["$" + (uuid.uuid4().hex * 2)[:43] for _ in range(50)]

    def one(handler, m):
        event_id = urllib.parse.unquote(m[1])
        if event_id in silent:
            time.sleep(0.5)  # until the others have arrived
            handler.close_connection = True
        elif event_id in events and event_id != unseen:
            handler.answer(200, {"origin": far.name, "origin_server_ts": 1, "pdus": [events[event_id]]})
        else:
            handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock"})

    ids = list(there.values())
    chain = [i for i in events if i not in ids and "state_key" in events[i]] + ids
    far.routes[:] = [
        (re.compile(rf"{FED}/v1/state_ids/"), lambda handler, _m: handler.answer(200, {"pdu_ids": ids, "auth_chain_ids": chain + silent})),
        (re.compile(rf"{FED}/v1/event/([^/?]+)"), one),
    ]
    far.put_routes[:] = [(re.compile(rf"{FED}/v1/get_missing_events/"), lambda handler, _m, _b: handler.answer(200, {"events": [events[fetched]]}))]

    def push():
        st, r = far.fed(hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}",
                        {"origin": far.name, "origin_server_ts": int(time.time() * 1000), "pdus": [events[pushed]], "edus": []})
        assert st == 200, (st, r)
        return r["pdus"][pushed]

    def classic(token, since=None):
        return ask(token, "GET", f"{API}/sync?timeout=0" + (f"&since={q(since)}" if since else ""))

    def sliding(token, pos=None):
        return ask(token, "POST", f"{SLIDING}?timeout=0" + (f"&pos={pos}" if pos else ""), {
            "conn_id": "gap", "extensions": {"e2ee": {"enabled": True}},
            "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 5, "required_state": [["m.room.member", "$ME"]]}}})

    before = order()
    first = push()
    # What did come of the state has a place in the stream by now, and the clients are past it.
    known = {token: (classic(token)["next_batch"], sliding(token)["pos"]) for token in (a, c)}
    silent.clear()
    second = push()
    now = state()
    check(first.get("error") and second == {} and now == there, f"the event after the gap comes in once the state is complete ({str(first)[:90]}, {second})")

    since, pos = known[a]
    r = classic(a, since)
    lists = [("classic sync", r.get("device_lists", {})), ("sliding sync", sliding(a, pos)["extensions"].get("e2ee", {}).get("device_lists", {})),
             ("/keys/changes", ask(a, "GET", f"{API}/keys/changes?from={q(since)}&to={q(r['next_batch'])}"))]
    for what, got in lists:
        changed, left = sorted(got.get("changed", [])), sorted(got.get("left", []))
        check(set(changed) >= {dora, emil} and fred not in changed, f"{what} tells alice's client who came ({changed})")
        check(fred in left and not {dora, emil} & set(left), f"and who went ({left})")

    since, pos = known[c]
    r = classic(c, since)["rooms"]
    room_left = r.get("leave", {}).get(room)
    said = [e["content"].get("body") for e in (room_left or {}).get("timeline", {}).get("events", [])]
    check(room_left is not None and room not in r.get("join", {}), f"classic sync tells carol's client that she is out ({ {k: list(v) for k, v in r.items()} })")
    check("after the gap" not in said, f"without what was said after that ({said})")
    r = sliding(c, pos)
    got = r["rooms"].get(room)
    said = [e["content"].get("body") for e in (got or {}).get("timeline", [])]
    own = [e["content"]["membership"] for e in (got or {}).get("required_state", []) + (got or {}).get("timeline", []) if e["type"] == "m.room.member" and e["state_key"] == carol]
    check(got is not None and own[-1:] == ["leave"], f"and so does sliding sync ({own}, {r['lists']['all']['count']} rooms)")
    check("after the gap" not in said, f"without what was said after that ({said})")
    again = classic(c, classic(c, since)["next_batch"]).get("rooms", {})
    check(room not in again.get("leave", {}), f"and once ({list(again)})")

    after_it = order()
    kept = [u for u in after_it if u in before and u not in (dora, fred, carol)]
    check(kept == [u for u in before if u in kept] and set(after_it) >= {alice, bob, dora, emil}, f"the others keep their place among the members ({after_it})")


if __name__ == "__main__":
    run_lab(["far"], run)
