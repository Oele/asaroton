#!/usr/bin/env python3
"""An upgraded room and its successor point at each other.

`/upgrade` leaves a tombstone in the old room that names the new one, and the new room's create
event names the old one in `predecessor`. Its `event_id` was the ID of a tombstone that was only
a draft and never sent, so a client that went to look for the event found nothing. For upgrades
between room versions 1 to 12, on a throwaway server:

  * into version 1 to 11, `predecessor.event_id` is the tombstone in the old room;
  * into version 12, where the new room's ID is the hash of its create event, there is no
    `event_id` (the spec: it may be left out), and the tombstone names that room;
  * there is one tombstone, the new room has the old one's name and version asked for, and the
    old room is closed for ordinary members: speaking and inviting there take level 50, or one
    more than `users_default` where that is higher, and never less than they took before;
  * levels that are strings, which versions 1 to 9 allow, come along as integers;
  * an upgrade that fails halfway, or that the user may not do, leaves the old room as it was,
    without a tombstone, and no new room; the next one works;
  * in a room with a policy server, the tombstone that is sent has its signature.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/upgradetest.py [--keep]     (--keep leaves the work directory and database)
"""
import urllib.parse

from fedlab import check, run_lab

API = "/_matrix/client/v3"
UPGRADES = (("1", "2"), ("1", "11"), ("2", "1"), ("2", "12"), ("6", "10"), ("11", "11"), ("11", "12"), ("12", "11"), ("12", "12"))


def q(text):
    return urllib.parse.quote(text, safe="")


def scenario(hs, peers):
    policy = peers["policy"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")

    def make_room(version, **extra):
        st, r = hs.req("POST", API + "/createRoom", {"preset": "public_chat", "room_version": version, "name": "Old hall", **extra}, a)
        assert st == 200, r
        return r["room_id"]

    def upgrade(room, version, token=a):
        return hs.req("POST", f"{API}/rooms/{q(room)}/upgrade", {"new_version": version}, token)

    def state(room, kind):
        """(event ID, content) of a state event, or None."""
        st, events = hs.req("GET", f"{API}/rooms/{q(room)}/state", None, a)
        assert st == 200, events
        return next(((e["event_id"], e["content"]) for e in events if e["type"] == kind), None)

    def tombstones(room):
        st, r = hs.req("GET", f"{API}/rooms/{q(room)}/messages?dir=b&limit=50", None, a)
        assert st == 200, r
        return [e for e in r["chunk"] if e["type"] == "m.room.tombstone"]

    def rooms():
        st, r = hs.req("GET", API + "/joined_rooms", None, a)
        assert st == 200, r
        return set(r["joined_rooms"])

    def say(room, token):
        return hs.req("PUT", f"{API}/rooms/{q(room)}/send/m.room.message/{q(room)}{token[-6:]}", {"msgtype": "m.text", "body": "hello?"}, token)[0]

    def linked(what, old, new, version):
        create_id, create = state(new, "m.room.create")
        predecessor = create.get("predecessor", {})
        left = tombstones(old)
        check([e["content"].get("replacement_room") for e in left] == [new], f"{what}: one tombstone in the old room, and it names the new one ({len(left)})")
        check(create.get("room_version") == version and predecessor.get("room_id") == old, f"{what}: the new room has the version and names the old one ({create})")
        if version == "12":
            check("event_id" not in predecessor and new[1:] == create_id[1:], f"{what}: predecessor names no event ({predecessor.get('event_id')})")
        else:
            named = predecessor.get("event_id")
            st, event = hs.req("GET", f"{API}/rooms/{q(old)}/event/{q(str(named))}", None, a)
            check(st == 200 and event.get("type") == "m.room.tombstone" and named == left[0]["event_id"] == state(old, "m.room.tombstone")[0],
                  f"{what}: predecessor names the tombstone ({st}, {event.get('type') or event.get('errcode')})")

    for before, after in UPGRADES:
        what = f"{before} to {after}"
        old = make_room(before)
        st, r = hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)
        assert st == 200, r
        st, r = upgrade(old, after)
        check(st == 200, f"{what}: upgraded ({st}, {r.get('error', '')})")
        if st != 200:
            continue
        linked(what, old, r["replacement_room"], after)
        name = state(r["replacement_room"], "m.room.name")
        check(name is not None and name[1] == {"name": "Old hall"}, f"{what}: the name came along ({name and name[1]})")
        check(say(old, b) == 403 and say(r["replacement_room"], a) == 200, f"{what}: talk goes on in the new room, not in the old one")

    print("-- how far the old room is closed")
    # What the levels are before the upgrade, and what `events_default` and `invite` are after it.
    # Room versions 1 to 9 allow a level as a string. No level can be higher than `highest`.
    highest = 2**53 - 1
    for version, levels, closed in (("11", {}, (50, 50)), ("11", {"users_default": 80}, (81, 81)), ("12", {"users_default": 49}, (50, 50)),
                                    ("12", {"users_default": 50, "invite": 90}, (51, 90)), ("9", {"users_default": "80", "invite": "95"}, (81, "95")), ("12", {"users_default": highest}, (highest, highest))):
        old = make_room(version)
        assert hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)[0] == 200
        st, r = hs.req("PUT", f"{API}/rooms/{q(old)}/state/m.room.power_levels/", {**state(old, "m.room.power_levels")[1], "invite": 0, **levels}, a)
        assert st == 200, r
        st, r = upgrade(old, version)
        after = state(old, "m.room.power_levels")[1]
        got = (after.get("events_default"), after.get("invite"))
        speaking = 200 if levels.get("users_default") == highest else 403
        check(st == 200 and got == closed and say(old, b) == speaking, f"version {version} with {levels}: {got} ({st}, {r.get('error', '')})")

    # Later versions allow integers only.
    for version in ("10", "12"):
        old = make_room("9")
        assert hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)[0] == 200
        levels = state(old, "m.room.power_levels")[1]
        levels |= {"ban": "60", "users": {**levels["users"], bob: " 40 "}, "events": {**levels["events"], "m.room.topic": "+30"}}
        st, r = hs.req("PUT", f"{API}/rooms/{q(old)}/state/m.room.power_levels/", levels, a)
        assert st == 200, r
        st, r = upgrade(old, version)
        new = state(r["replacement_room"], "m.room.power_levels")[1] if st == 200 else {"users": {}, "events": {}}
        got = [new.get("ban"), new["users"].get(bob), new["events"].get("m.room.topic")]
        check(got == [60, 40, 30], f"version 9 to {version}: levels that are strings become integers ({got}, {st}, {r.get('error', '')})")

    print("-- upgrades that do not happen")
    old = make_room("11")
    assert hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)[0] == 200
    before = rooms()
    st, r = upgrade(old, "2", b)
    check(st == 403 and rooms() == before and not tombstones(old), f"a member without the power for it: refused, no new room, no tombstone ({st})")
    st, r = upgrade(old, "org.example.none")
    check(st == 400 and r.get("errcode") == "M_UNSUPPORTED_ROOM_VERSION" and rooms() == before and not tombstones(old), f"an unknown version alike ({st}, {r.get('errcode')})")
    # The creator of a version 12 room may ask more for an event than anyone can have in an
    # older version, so the successor cannot be given its name.
    old = make_room("12", power_level_content_override={"events": {"m.room.name": 150}})
    before = rooms()
    st, r = upgrade(old, "11")
    check(st >= 400 and rooms() == before and not tombstones(old), f"one that fails while the new room is written: no new room, no tombstone ({st}, {r.get('error')})")
    check(say(old, a) == 200, "and the old room goes on")
    st, r = upgrade(old, "12")
    check(st == 200, f"the next upgrade of that room works ({st})")
    if st == 200:
        linked("after a failure", old, r["replacement_room"], "12")

    print("-- a room with a policy server")
    policy.policy_mode = "sign"
    for version, asked in (("11", 1), ("12", 2)):
        old = make_room("11")
        policy.join(hs.fed, old, "guard")
        st, r = hs.req("PUT", f"{API}/rooms/{q(old)}/state/m.room.policy/", policy.policy_content(), a)
        assert st == 200, r
        st, r = upgrade(old, version)
        check(st == 200, f"11 to {version} with a policy server ({st}, {r.get('error', '')})")
        if st != 200:
            continue
        linked(f"11 to {version} with a policy server", old, r["replacement_room"], version)
        shown = [e for e in policy.policy_asked() if e["type"] == "m.room.tombstone" and e["room_id"] == old]
        st, r = policy.fed(hs.fed, "GET", f"/_matrix/federation/v1/event/{q(tombstones(old)[0]['event_id'])}")
        sent = r["pdus"][0] if st == 200 else {}
        check(sent.get("type") == "m.room.tombstone" and policy.policy_signed(sent) and len(shown) == asked,
              f"the tombstone that was sent has the policy server's signature, asked for {asked}x ({st}, {len(shown)})")


if __name__ == "__main__":
    run_lab(["policy"], scenario)
