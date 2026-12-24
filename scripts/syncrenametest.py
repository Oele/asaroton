#!/usr/bin/env python3
"""Changing your own name or picture is not a new join in `/sync`.

Both are a join on top of a join. `/sync` took each for coming into the room and sent it whole:
`limited: true`, all state and the old timeline once more, in every room the user is in (tracker
#454, found with Sytest). What is checked, with Alice syncing:

  * after a new name (for all rooms and for one) and a new picture: one event in the timeline, not
    limited, no state; with `use_state_after` that one event as state; also for a waiting sync, and
    several changes in one window;
  * nobody else shows up in `device_lists` for it, in `/sync` and in `/keys/changes`;
  * a change that falls out of a short timeline comes in `state`;
  * a real arrival still sends the room whole: a first join, an accepted invitation, leaving and
    coming back, a kick and coming back, a ban lifted, each in one window and with a new name before or
    after it;
  * a room of another server: a new name there is one event, and leaving and joining again at once,
    when that server may not know of the leave yet, is an arrival;
  * sliding sync, which had it right, does not call the room new.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/syncrenametest.py [--keep]     (--keep leaves the work directory and database)
"""
import itertools, threading, time
from urllib.parse import quote

from fedlab import check, run_pair

API = "/_matrix/client/v3"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"


def scenario(hs, other_hs):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    names = (f"Alice {n}" for n in itertools.count(1))

    def req(method, path, body=None, token=a):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def new_room(token=b, preset="public_chat"):
        return req("POST", API + "/createRoom", {"preset": preset, "name": "Room"}, token)["room_id"]

    def act(room, what, token=a, **body):
        req("POST", f"{API}/rooms/{quote(room)}/{what}", body, token)

    def say(room, n=1, token=b):
        for _ in range(n):
            hs.message(token, room, "hello")

    def sync(since=None, **params):
        query = "".join(f"&{k}={quote(str(v))}" for k, v in {**params, **({"since": since} if since else {})}.items())
        r = req("GET", f"{API}/sync?{'timeout=0' if 'timeout' not in params else ''}{query}")
        return r, r["next_batch"]

    def joined(r, room):
        return r.get("rooms", {}).get("join", {}).get(room, {})

    def rename(room=None):
        """A new name in all rooms, or in one."""
        name = next(names)
        if room is None:
            req("PUT", f"{API}/profile/{quote(alice)}/displayname", {"displayname": name})
        else:
            req("PUT", f"{API}/rooms/{quote(room)}/state/m.room.member/{quote(alice)}", {"membership": "join", "displayname": name})
        return name

    def shown(got, *own):
        """Whether the room's part is these new names (or pictures) of Alice's and no more."""
        line = got.get("timeline", {})
        content = [e["content"].get("displayname") if e["type"] == "m.room.member" else e["type"] for e in line.get("events", [])]
        return line.get("limited") is False and content == list(own)

    room = new_room()
    act(room, "join")
    say(room, 5)
    _, since = sync()

    # ---- a new name or picture
    name = rename()
    r, after = sync(since)
    got = joined(r, room)
    check(shown(got, name), "a new name in all rooms is one event in a timeline that is not limited")
    check(got.get("state", {}).get("events") == [], f"and no state comes with it ({len(got.get('state', {}).get('events', []))} events)")
    check(r["device_lists"]["changed"] == [], f"nobody's devices are to be fetched for it ({r['device_lists']['changed']})")
    changes = req("GET", f"{API}/keys/changes?from={since}&to={after}")
    check(changes["changed"] == [], f"also according to /keys/changes ({changes['changed']})")
    r, _ = sync(since, use_state_after="true")
    got = joined(r, room)
    state = [(e["type"], e["content"].get("displayname")) for e in got.get("state_after", {}).get("events", [])]
    check(shown(got, name) and state == [("m.room.member", name)], f"with use_state_after it is the only state too ({state})")
    since = after

    name = rename(room)
    r, since = sync(since)
    check(shown(joined(r, room), name), "a new name in one room, by its state, is one event too")

    req("PUT", f"{API}/profile/{quote(alice)}/avatar_url", {"avatar_url": "mxc://pictures.test/one"})
    r, since = sync(since)
    line = joined(r, room).get("timeline", {})
    pictures = [e["content"].get("avatar_url") for e in line.get("events", [])]
    check(line.get("limited") is False and pictures == ["mxc://pictures.test/one"], f"so is a new picture ({pictures})")

    several = [rename(room) for _ in range(3)]
    say(room)
    r, since = sync(since)
    check(shown(joined(r, room), *several, "m.room.message"), "three new names and a message are those four events")

    answer = []
    waiting = threading.Thread(target=lambda: answer.append(sync(since, timeout=10000)))
    waiting.start()
    time.sleep(0.5)
    began = time.monotonic()
    name = rename(room)
    waiting.join()
    r, since = answer[0]
    check(shown(joined(r, room), name) and time.monotonic() - began < 5, "a waiting sync gets just that event as well")

    r, _ = sync(since, full_state="true")
    got = joined(r, room)
    check(got["timeline"]["events"] == [] and "m.room.create" in {e["type"] for e in got["state"]["events"]}, "full_state still gives all state, with an empty timeline")

    # ---- the change falls out of the timeline
    name = rename(room)
    say(room, 12)
    r, since = sync(since)
    got = joined(r, room)
    state = [(e["type"], e["content"].get("displayname")) for e in got["state"]["events"]]
    check(got["timeline"]["limited"] is True and len(got["timeline"]["events"]) == 10 and state == [("m.room.member", name)], f"a new name before a short timeline comes in state ({state})")

    # ---- real arrivals
    def whole(r, room, what, owner=bob):
        got = joined(r, room)
        types = {e["type"] for part in ("state", "timeline") for e in got.get(part, {}).get("events", [])}
        check(got.get("timeline", {}).get("limited") is True and {"m.room.create", "m.room.power_levels", "m.room.name"} <= types and owner in r["device_lists"]["changed"], f"{what} sends the room whole")

    other = new_room()
    say(other, 12)
    act(other, "join")
    r, since = sync(since)
    whole(r, other, "a first join")

    other = new_room()
    act(other, "join")
    rename(other)
    r, since = sync(since)
    whole(r, other, "a join and a new name in one window")

    other = new_room(preset="private_chat")
    act(other, "invite", b, user_id=alice)
    r, since = sync(since)
    check(other in r["rooms"].get("invite", {}), "an invitation arrives")
    act(other, "join")
    r, since = sync(since)
    whole(r, other, "accepting it")

    def back(what, *steps):
        nonlocal since
        for step in steps:
            step()
        r, since = sync(since)
        whole(r, room, what)

    leave, join = (lambda: act(room, "leave")), (lambda: act(room, "join"))
    kick = lambda: act(room, "kick", b, user_id=alice)
    back("leaving and coming back in one window", leave, join)
    back("the same with a new name before and after", lambda: rename(room), leave, join, lambda: rename(room))
    back("a kick and coming back", kick, join)
    back("a ban, lifted, and coming back", lambda: act(room, "ban", b, user_id=alice), lambda: act(room, "unban", b, user_id=alice), join)
    back("leaving, an invitation and accepting it", leave, lambda: act(room, "invite", b, user_id=alice), join)
    back("leaving and coming back with a full timeline after it", leave, join, lambda: say(room, 12))

    # ---- a room of another server
    cat, c = other_hs.register("cat")
    st, made = other_hs.req("POST", API + "/createRoom", {"preset": "public_chat", "name": "Far"}, c)
    assert st == 200, made
    far = made["room_id"]
    come = lambda: req("POST", f"{API}/join/{quote(far)}?server_name={quote(other_hs.name)}", {})
    come()
    r, since = sync(since)
    whole(r, far, "joining a room of another server", cat)
    name = rename(far)
    r, since = sync(since)
    check(shown(joined(r, far), name), "a new name there is one event")
    act(far, "leave")
    come()
    r, since = sync(since)
    whole(r, far, "leaving it and joining again at once", cat)
    act(far, "leave")
    r, since = sync(since)
    check(far in r["rooms"].get("leave", {}), "leaving it is told")
    come()
    r, since = sync(since)
    whole(r, far, "joining again after that", cat)

    # ---- sliding sync
    body = {"lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 10, "required_state": [["m.room.create", ""]]}}}
    r = req("POST", SLIDING, body)
    name = rename(room)
    r = req("POST", f"{SLIDING}?pos={r['pos']}", body)
    got = r["rooms"][room]
    check([e["content"].get("displayname") for e in got["timeline"]] == [name] and not got.get("initial") and not got.get("limited"),
          "sliding sync gives a new name as one event in a known room")


if __name__ == "__main__":
    run_pair(scenario)
