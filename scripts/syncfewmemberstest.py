#!/usr/bin/env python3
"""A sync has few members of a large room read when it needs few of them.

Alice is in a room with a few hundred members of another server. No statement of a sync reads
as many memberships as there are members, and the answers are right:

  * a first sync with lazily loaded members, and one with `full_state`, give her own membership
    and those of who spoke; `state_after` also gives a membership that the timeline shows;
  * a first sync gives the presence of everybody in the room who has one, a later one that of who
    has news, and neither that of someone in no room of hers;
  * a sync names those whose devices changed, more than a hundred, and `/keys/changes` does too;
    who left the room is in `left`, unless they are in another room of hers.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/syncfewmemberstest.py [--keep]
"""
import json, os, re, uuid
from urllib.parse import quote

os.environ["RUST_LOG"] = "info,sqlx::query=debug"

from fedlab import check, run_lab, wait_for

API = "/_matrix/client/v3"
SIZE, CHANGED = 260, 130
TABLES = ("room_memberships", "current_state_events", "state_groups_state")
FILTER = {"room": {"state": {"lazy_load_members": True}, "timeline": {"limit": 3}}}


def run(hs, peers):
    peer = peers["peer"]
    alice, a = hs.register("alice")

    def ok(method, path, body=None):
        st, r = hs.req(method, API + path, body, a)
        assert st == 200, (path, st, r)
        return r

    room, other = [ok("POST", "/createRoom", {"preset": "public_chat", "room_version": "11", "name": "Large"})["room_id"] for _ in range(2)]
    path = f"/rooms/{quote(room)}"
    for n in range(SIZE):
        peer.join(hs.fed, room, f"u{n}")
    users = [f"@u{n}:{peer.name}" for n in range(SIZE)]
    peer.join(hs.fed, other, "u0")
    assert wait_for(lambda: len(ok("GET", f"{path}/joined_members")["joined"]) == SIZE + 1, 10)

    def edus(edus):
        for n in range(0, len(edus), 50):
            st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                             {"origin": peer.name, "origin_server_ts": 1, "pdus": [], "edus": edus[n:n + 50]})
            assert st == 200, r

    def presence(**states):
        edus([{"edu_type": "m.presence", "content": {"push": [
            {"user_id": f"@{user}:{peer.name}", "presence": state, "last_active_ago": 1} for user, state in states.items()]}}])

    def few(what, ask):
        """What `ask` returns; no statement meanwhile may have read a row for each member."""
        before = len(hs.log_lines("rows_returned="))
        answer = ask()
        lines = [line for line in hs.log_lines("rows_returned=")[before:] if any(table in line for table in TABLES)]
        most = max(int(re.search(r"rows_returned=(\d+)", line)[1]) for line in lines)
        check(most < SIZE, f"{what}: no statement reads all {SIZE} members (most rows: {most})")
        return answer

    def sync(since=None, **query):
        query = "".join(f"&{key}={value}" for key, value in query.items()) + (f"&since={since}" if since else "")
        r = ok("GET", f"/sync?timeout=0&filter={quote(json.dumps(FILTER))}{query}")
        got = r["rooms"].get("join", {}).get(room, {})
        state = got.get("state_after" if "use_state_after" in query else "state", {}).get("events", [])
        return r, {e["state_key"]: e["content"]["membership"] for e in state if e["type"] == "m.room.member"}, state

    def seen(r):
        return {e["sender"].split(":")[0][1:]: e["content"]["presence"] for e in r.get("presence", {}).get("events", []) if e["sender"] != alice}

    def say(text):
        ok("PUT", f"{path}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": text})

    presence(u1="online", u2="unavailable", stranger="online")
    for n in range(3):
        say(f"message {n}")
    kinds = {"m.room.create", "m.room.power_levels", "m.room.join_rules", "m.room.history_visibility"}

    r, members, state = few("a first sync", sync)
    since = r["next_batch"]
    check(members == {alice: "join"}, f"it gives her own membership ({members})")
    check(kinds <= {e["type"] for e in state}, "and all other state")
    check(seen(r) == {"u1": "online", "u2": "unavailable"}, f"and the presence of who is in the room ({seen(r)})")

    r, members, _ = few("full_state from a token", lambda: sync(since, full_state="true"))
    check(members == {alice: "join"}, f"it gives her own membership ({members})")

    bob, _ = hs.register("bob")
    ok("POST", f"{path}/invite", {"user_id": bob})
    r, members, _ = few("a first sync with state_after", lambda: sync(use_state_after="true"))
    check(members == {alice: "join", bob: "invite"}, f"it gives her membership and the one in the timeline ({members})")
    r, members, _ = few("a first sync after the invitation", sync)
    check(members == {alice: "join"}, f"it does not give what the timeline has ({members})")

    since = r["next_batch"]
    presence(u3="online", stranger="unavailable")
    r, _, _ = few("news of presence", lambda: sync(since))
    check(seen(r) == {"u3": "online"}, f"it gives that of who is in the room ({seen(r)})")

    since = r["next_batch"]
    edus([{"edu_type": "m.device_list_update", "content": {
        "user_id": user, "device_id": "D", "stream_id": 5, "prev_id": [], "deleted": True}} for user in users[:CHANGED] + [f"@stranger:{peer.name}"]])
    r, _, _ = few(f"changed devices of {CHANGED} users", lambda: sync(since))
    lists = r.get("device_lists", {})
    check(set(lists.get("changed", [])) == set(users[:CHANGED]), f"it names them ({len(lists.get('changed', []))})")
    to = r["next_batch"]
    r = few("/keys/changes", lambda: ok("GET", f"/keys/changes?from={since}&to={to}"))
    check(set(r["changed"]) == set(users[:CHANGED]) and not r["left"], f"it names them ({len(r['changed'])})")

    # A few leave, one of whom is in the other room too.
    for n in range(3):
        ok("POST", f"{path}/kick", {"user_id": users[n]})
    r, _, _ = few("three members who left", lambda: sync(to))
    lists = r.get("device_lists", {})
    check(set(lists.get("left", [])) == set(users[1:3]), f"it names those in no other room ({lists.get('left', [])})")


if __name__ == "__main__":
    run_lab(["peer"], run)
