#!/usr/bin/env python3
"""A name for one room only: a member sets its own join event with `PUT /state`.

- Bob, joined, sends `PUT /state/m.room.member/{bob}` with `{"membership": "join",
  "displayname": ...}`: a new join event with that name, which the room's state, `/members`
  and Alice's `/sync` show. (Asaroton returned the existing join and kept the profile's
  name, found by Smaltino's iOS test on 2026-12-19.)
- The same content again, and a copy of the current event's content, return that event.
- A plain `/join` again changes nothing; the room keeps the name.
- The user directory lists and finds Bob under the profile's name, not the room's, also for
  Alice, who shares the room (Complement's TestRoomSpecificUsername*).
- `{"membership": "join"}` alone is a new join event with the profile's name again.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/roomnametest.py [--keep]
"""
import urllib.parse

from fedlab import check, run_lab

q = urllib.parse.quote
API = "/_matrix/client/v3"


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    st, r = hs.req("POST", API + "/createRoom", {"preset": "public_chat"}, a)
    room = r["room_id"]
    path = f"{API}/rooms/{q(room, safe='')}"
    member = f"{path}/state/m.room.member/{q(bob, safe='')}"
    st, r = hs.req("POST", path + "/join", {}, b)
    check(st == 200, f"Bob joins ({st}, {r})")
    st, joined = hs.req("GET", member + "?format=event", None, b)
    st, r = hs.req("GET", f"{API}/profile/{q(bob, safe='')}/displayname", None, b)
    profile_name = r.get("displayname")
    st, r = hs.req("GET", API + "/sync?timeout=0", None, a)
    since = r["next_batch"]

    name = "Zebedeus per-room"
    st, r = hs.req("PUT", member, {"membership": "join", "displayname": name}, b)
    renamed = r.get("event_id")
    check(st == 200 and renamed and renamed != joined.get("event_id"),
          f"PUT with a name for this room: a new join event ({st}, {renamed} after {joined.get('event_id')})")
    st, r = hs.req("GET", member, None, a)
    check(r.get("displayname") == name and r.get("membership") == "join",
          f"the room's state has the name ({r})")
    st, r = hs.req("GET", path + "/members", None, a)
    names = {e["state_key"]: e["content"].get("displayname") for e in r.get("chunk", [])}
    check(names.get(bob) == name, f"/members has the name ({names.get(bob)})")
    st, r = hs.req("GET", API + "/sync?timeout=0&since=" + q(since), None, a)
    events = r.get("rooms", {}).get("join", {}).get(room, {}).get("timeline", {}).get("events", [])
    seen = [(e["event_id"], e["content"].get("displayname")) for e in events
            if e["type"] == "m.room.member" and e.get("state_key") == bob]
    check(seen == [(renamed, name)], f"Alice's /sync has the new join event ({seen})")

    st, r = hs.req("PUT", member, {"membership": "join", "displayname": name}, b)
    check(st == 200 and r.get("event_id") == renamed, f"the same content again: the same event ({r})")
    st, current = hs.req("GET", member, None, b)
    st, r = hs.req("PUT", member, current, b)
    check(st == 200 and r.get("event_id") == renamed,
          f"a copy of the current content: the same event ({r})")
    st, r = hs.req("POST", path + "/join", {}, b)
    st, after = hs.req("GET", member + "?format=event", None, a)
    check(after.get("event_id") == renamed and after.get("content", {}).get("displayname") == name,
          f"a plain /join again changes nothing ({after.get('event_id')}, {after.get('content')})")

    # The user directory keeps to the profile, also for someone who shares the room.
    search = API + "/user_directory/search"
    st, r = hs.req("POST", search, {"search_term": profile_name}, a)
    found = [(u["user_id"], u.get("display_name")) for u in r.get("results", [])]
    check(found == [(bob, profile_name)], f"the directory finds Bob under the profile's name ({found})")
    st, r = hs.req("POST", search, {"search_term": "Zebedeus"}, a)
    check(st == 200 and r.get("results") == [], f"... and not under the room's name ({r})")

    st, r = hs.req("PUT", member, {"membership": "join"}, b)
    reset = r.get("event_id")
    st, after = hs.req("GET", member, None, a)
    check(st == 200 and reset not in (None, renamed) and after.get("displayname") == profile_name,
          f"membership alone: a new join event with the profile's name ({reset}, {after})")


if __name__ == "__main__":
    run_lab([], run)
