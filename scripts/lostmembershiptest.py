#!/usr/bin/env python3
"""Someone whom state resolution puts out of a room is told so.

Two servers can disagree for a moment. Carol joins a public room here, while the room's admin on
another server closes it: neither saw the other's event. State resolution then takes the closed
door, and Carol's join does not hold: the room has no membership event of hers at all any more.
Her membership was dropped here without a word, so that her client went on showing a room that she
could not send to.

Now her classic and sliding sync say that she left, also when she only comes back later, and she can
be invited and join again. Every server that has the room accepts that join.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/lostmembershiptest.py [--keep]
"""
import json, sys, time, uuid
from urllib.parse import quote

from fedlab import check, run_lab, signed_event, wait_for

API = "/_matrix/client/v3"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def scenario(hs, peers, version):
    mock = peers["mock"]
    tag = uuid.uuid4().hex[:6]
    alice, a = hs.register(f"alice{tag}")
    carol, c = hs.register(f"carol{tag}")
    dave, d = hs.register(f"dave{tag}")

    def call(method, path, body=None, token=a):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    room = call("POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": version})["room_id"]
    here = f"{API}/rooms/{quote(room)}"
    bob = mock.join(hs.fed, room, "bob", version)
    levels = call("GET", f"{here}/state/m.room.power_levels")
    levels["users"][bob] = 90
    call("PUT", f"{here}/state/m.room.power_levels", levels)
    before = call("PUT", f"{here}/send/m.room.message/1", {"msgtype": "m.text", "body": "before"})["event_id"]
    state = {(e["type"], e["state_key"]): e["event_id"] for e in call("GET", f"{here}/state")}

    def slide(token, pos=None):
        path = SLIDING + "?timeout=0" + (f"&pos={quote(pos)}" if pos else "")
        return call("POST", path, {"conn_id": "one", "lists": {"all": {"ranges": [[0, 20]], "timeline_limit": 5,
                    "required_state": [["m.room.member", "$ME"], ["m.room.name", ""]]}}}, token)

    # Carol's client is there all the time; Dave's comes back only after more has happened.
    tokens, positions = {}, {}
    for token in (c, d):
        call("POST", f"{API}/join/{quote(room)}", {}, token)
        tokens[token] = call("GET", f"{API}/sync?timeout=0", None, token)["next_batch"]
        positions[token] = slide(token)["pos"]
    after = call("PUT", f"{here}/send/m.room.message/2", {"msgtype": "m.text", "body": "after"})["event_id"]

    clock = int(time.time() * 1000) + 1000
    auth = [state[k] for k in (("m.room.power_levels", ""), ("m.room.member", bob))]
    if version != "12":
        auth.append(state[("m.room.create", "")])
    closed, event = signed_event(mock.name, mock.key, "ed25519:k1", {
        "type": "m.room.join_rules", "state_key": "", "room_id": room, "sender": bob, "content": {"join_rule": "invite"},
        "auth_events": auth, "prev_events": [before], "depth": 50, "origin_server_ts": clock})
    st, r = mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                     {"origin": mock.name, "origin_server_ts": clock, "pdus": [event], "edus": []})
    assert st == 200 and r["pdus"][closed] == {}, (st, r)
    say = lambda ok, what: check(ok, f"version {version}: {what}")
    rule = lambda: call("GET", f"{here}/state/m.room.join_rules")["join_rule"]
    say(wait_for(lambda: rule() == "invite", 10, 0.2), "the room is closed")
    members = {e["state_key"] for e in call("GET", f"{here}/members?membership=join")["chunk"]}
    say(members == {alice, bob}, f"those who joined meanwhile are not in it ({members})")
    st, r = hs.req("PUT", f"{here}/send/m.room.message/3", {"msgtype": "m.text", "body": "?"}, c)
    say(st == 403, f"and cannot send to it ({st})")

    def told(token, user, who):
        got = call("GET", f"{API}/sync?timeout=0&since={quote(tokens[token])}", None, token)
        rooms = {kind: list(found) for kind, found in got["rooms"].items() if found}
        say(rooms == {"leave": [room]}, f"classic sync tells {who} that they left ({rooms})")
        left = got["rooms"].get("leave", {}).get(room, {})
        events = left.get("timeline", {}).get("events", []) + left.get("state", {}).get("events", [])
        own = [e["content"].get("membership") for e in events if e.get("state_key") == user]
        say("leave" in own, f"with {who}'s own leave ({own})")
        leaked = [e for e in events if e["event_id"] in secrets]
        say(not leaked, f"and nothing from after it ({len(leaked)})")
        again = call("GET", f"{API}/sync?timeout=0&since={quote(got['next_batch'])}", None, token)
        say(not any(again["rooms"].values()), f"once ({again['rooms']})")
        got = slide(token, positions[token])["rooms"].get(room, {})
        own = [e["content"].get("membership") for e in got.get("required_state", []) + got.get("timeline", [])
               if e.get("state_key") == user]
        say("leave" in own, f"sliding sync tells {who} too ({own}, {sorted(got)})")

    secrets = []
    told(c, carol, "Carol")
    # Every next event compares the room's state with what is stored.
    for n in range(4, 6):
        secrets.append(call("PUT", f"{here}/send/m.room.message/{n}", {"msgtype": "m.text", "body": "among us"})["event_id"])
    clock += 10
    told(d, dave, "Dave")
    st, r = hs.req("GET", f"{here}/messages?dir=b&limit=50", None, c)
    seen = [e["event_id"] for e in r.get("chunk", [])]
    say(not set(seen) & set(secrets), f"Carol does not read what was said after ({st}, {len(seen)} events)")
    call("PUT", f"{here}/state/m.room.name/", {"name": "among us"})
    st, r = hs.req("GET", f"{here}/state", None, c)
    names = [e["content"] for e in r if e["type"] == "m.room.name"] if st == 200 else r
    say(st == 200 and not names, f"nor how the room is called since ({st}, {names})")
    st, r = hs.req("GET", f"{here}/members", None, c)
    say(st == 200 and carol in {e["state_key"] for e in r["chunk"]}, f"she gets its state as it was when she was in it ({st})")
    fresh = call("GET", f"{API}/sync?timeout=0", None, c)["rooms"]
    say(room not in fresh.get("join", {}), "a new login does not show the room as joined")
    state = {e["state_key"] for e in call("GET", f"{here}/state") if e["type"] == "m.room.member"}
    say(state == {alice, bob}, f"the room's state has no event of theirs ({state})")

    call("POST", f"{here}/invite", {"user_id": carol})
    invited = call("GET", f"{API}/sync?timeout=0&since={quote(tokens[c])}", None, c)["rooms"]
    say(room in invited.get("invite", {}), "Carol can be invited again")
    call("POST", f"{API}/join/{quote(room)}", {}, c)
    joined = call("GET", f"{API}/sync?timeout=0&since={quote(tokens[c])}", None, c)["rooms"]
    say(room in joined.get("join", {}), "and is back in the room")
    mine = call("GET", f"{here}/state/m.room.member/{quote(carol)}?format=event", None, c)
    st, r = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/event_auth/{quote(room)}/{quote(mine['event_id'])}")
    chain = [(e["type"], e.get("state_key"), e["content"].get("membership")) for e in r.get("auth_chain", [])]
    say(st == 200 and ("m.room.member", carol, "invite") in chain and ("m.room.member", carol, "leave") not in chain,
        "with a join that names the invitation, and no leave that only this server knows")


def run(hs, peers):
    for version in ("10", "11", "12"):
        scenario(hs, peers, version)


if __name__ == "__main__":
    run_lab(["mock"], run)
