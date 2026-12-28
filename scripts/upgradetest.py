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
  * in version 12 a tombstone takes more than other state events, whatever it took before;
  * a creator of a room of version 12 has a level in the new room of an earlier version, as high
    as any that the room names: they can do there what they could, so also upgrade it again;
  * an upgrade that fails halfway, or that the user may not do, leaves the old room as it was,
    without a tombstone, and no new room; the next one works;
  * in a room with a policy server, the tombstone that is sent has its signature;
  * the rooms in a space come along in their order, and so do the spaces that a room is in and
    its slots for calls. What was taken out of a space does not, and what the upgrader could not
    send in the new room does not stop the upgrade;
  * the aliases of this server lead to the new room and are its main address. An alias of another
    server still leads to the old room, and stays there;
  * the new room takes the place of the old one in the directory;
  * the user's notification choice for the old room comes along when they join the new one, and
    does not return over what they chose there since.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/upgradetest.py [--keep]     (--keep leaves the work directory and database)
"""
import re, time, urllib.parse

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

    def state(room, kind, token=a):
        """(event ID, content) of a state event, or None."""
        st, events = hs.req("GET", f"{API}/rooms/{q(room)}/state", None, token)
        assert st == 200, events
        return next(((e["event_id"], e["content"]) for e in events if e["type"] == kind), None)

    def tombstones(room):
        st, r = hs.req("GET", f"{API}/rooms/{q(room)}/messages?dir=b&limit=50", None, a)
        assert st == 200, r
        return [e for e in r["chunk"] if e["type"] == "m.room.tombstone"]

    def rooms(token=a):
        st, r = hs.req("GET", API + "/joined_rooms", None, token)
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

    # From version 12 on a tombstone takes more than other state events, whatever the old room says.
    for before, after, levels, level in (
            ("11", "12", {"events": {}}, 150), ("11", "12", {"events": {"m.room.tombstone": 50}}, 150), ("11", "12", {"events": {"m.room.tombstone": 100}}, 100),
            ("11", "12", {"events": {"m.room.tombstone": 100}, "state_default": 100}, 150), ("9", "12", {"events": {"m.room.tombstone": "50"}}, 150),
            ("12", "12", {"events": {"m.room.tombstone": 160}, "state_default": 160}, 161), ("6", "11", {"events": {"m.room.tombstone": 50}}, 50)):
        old = make_room(before)
        st, r = hs.req("PUT", f"{API}/rooms/{q(old)}/state/m.room.power_levels/", {**state(old, "m.room.power_levels")[1], **levels}, a)
        assert st == 200, r
        st, r = upgrade(old, after)
        got = state(r["replacement_room"], "m.room.power_levels")[1]["events"].get("m.room.tombstone") if st == 200 else r
        check(got == level, f"version {before} to {after} with {levels}: a tombstone takes {got}")

    # Before version 12 a creator has a level as everybody else. Nobody had one above theirs.
    low = {"events": {"m.room.tombstone": 60}}
    for levels, power in (({}, 150), ({"events": {"m.room.name": 120, "m.room.power_levels": 160, "m.room.tombstone": 110}}, 160),
                          ({**low, "users": {bob: 170}}, 170), ({**low, "notifications": {"room": 200}}, 200), ({**low, "kick": 90}, 100)):
        old = make_room("12")
        assert hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)[0] == 200
        before = {**state(old, "m.room.power_levels")[1], "users": {bob: 100}, **levels}
        st, r = hs.req("PUT", f"{API}/rooms/{q(old)}/state/m.room.power_levels/", before, a)
        assert st == 200, r
        st, r = upgrade(old, "11")
        new = r.get("replacement_room")
        got = state(new, "m.room.power_levels")[1] if st == 200 else r
        check(got == {**before, "users": {**before["users"], alice: power}}, f"version 12 to 11 with {levels}: its creator has {power} there, and the other levels stay ({got if st != 200 else got['users']})")
        if st == 200:
            st, r = hs.req("PUT", f"{API}/rooms/{q(new)}/state/m.room.power_levels/", {**got, "events": {}, "notifications": {}}, a)
            again, _ = upgrade(new, "11")
            check((st, again) == (200, 200), f"they can change the levels, and upgrade it again ({st}, {again})")

    print("-- upgrades that do not happen")
    old = make_room("11")
    assert hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)[0] == 200
    before = rooms()
    st, r = upgrade(old, "2", b)
    check(st == 403 and rooms() == before and not tombstones(old), f"a member without the power for it: refused, no new room, no tombstone ({st})")
    st, r = upgrade(old, "org.example.none")
    check(st == 400 and r.get("errcode") == "M_UNSUPPORTED_ROOM_VERSION" and rooms() == before and not tombstones(old), f"an unknown version alike ({st}, {r.get('errcode')})")
    # Bob may not set the name that Alice gave the room, so he cannot give it to the successor.
    old = make_room("11", power_level_content_override={"users": {alice: 150, bob: 50}, "events": {"m.room.name": 150, "m.room.tombstone": 50}})
    assert hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)[0] == 200
    before = rooms(b)
    st, r = upgrade(old, "11", b)
    check(st >= 400 and rooms(b) == before and not tombstones(old), f"one that fails while the new room is written: no new room, no tombstone ({st}, {r.get('error')})")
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

    print("-- what comes along")

    def put_state(room, kind, key, content, token=a):
        st, r = hs.req("PUT", f"{API}/rooms/{q(room)}/state/{q(kind)}/{q(key)}", content, token)
        assert st == 200, r

    def keyed(room, kind):
        """{state key: content} of the state events of a type."""
        st, events = hs.req("GET", f"{API}/rooms/{q(room)}/state", None, a)
        assert st == 200, events
        return {e["state_key"]: e["content"] for e in events if e["type"] == kind}

    def children(room):
        """The rooms of a space in their order, as /hierarchy gives it."""
        st, r = hs.req("GET", f"/_matrix/client/v1/rooms/{q(room)}/hierarchy?limit=1&max_depth=0", None, a)
        return [e["state_key"] for e in r["rooms"][0]["children_state"]] if st == 200 else None

    MANY = 300
    for version in ("11", "12"):
        what = f"a space, 11 to {version}"
        space = make_room("11", creation_content={"type": "m.space"})
        for n in range(MANY):
            put_state(space, "m.space.child", f"!room{n}:elsewhere.example", {"via": ["elsewhere.example"], **({"order": f"{MANY - n:04}"} if n < 10 else {"suggested": n % 2 == 0})})
        put_state(space, "m.space.child", "!removed:elsewhere.example", {})
        put_state(space, "m.space.parent", "!above:elsewhere.example", {"via": ["elsewhere.example"], "canonical": True})
        put_state(space, "m.space.parent", "!former:elsewhere.example", {})
        before, contents = children(space), keyed(space, "m.space.child")
        contents.pop("!removed:elsewhere.example")
        started = time.time()
        st, r = upgrade(space, version)
        took = time.time() - started
        new = r.get("replacement_room")
        assert st == 200, r
        check(len(before) == MANY and children(new) == before, f"{what}: its {MANY} rooms are in the new one, in the same order")
        check(keyed(new, "m.space.child") == contents, f"{what}: as they were, without the one that was taken out ({len(keyed(new, 'm.space.child'))})")
        check(keyed(new, "m.space.parent") == {"!above:elsewhere.example": {"via": ["elsewhere.example"], "canonical": True}}, f"{what}: and the space that it is in itself")
        check(took < 20, f"{what}: in {took:.1f} s")

    old = make_room("11")
    slots = {"org.example.app#main": {"status": "open", "application": {"type": "org.example.app"}}, "org.example.app#none": {}}
    for key, content in slots.items():
        put_state(old, "m.rtc.slot", key, content)
    st, r = upgrade(old, "12")
    slots.pop("org.example.app#none")
    check(st == 200 and keyed(r["replacement_room"], "m.rtc.slot") == slots, f"the slots for calls ({st})")
    old = make_room("11", creation_content={"type": "m.space"}, power_level_content_override={
        "users": {alice: 150, bob: 50}, "events": {"m.space.child": 150, "m.room.tombstone": 50}})
    put_state(old, "m.space.child", "!room:elsewhere.example", {"via": ["elsewhere.example"]})
    assert hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)[0] == 200
    st, r = upgrade(old, "11", b)
    check(st == 200 and state(r["replacement_room"], "m.space.child", b) is None, f"the upgrade goes on without what the upgrader may not send ({st}, {r.get('error', '')})")

    print("-- aliases and the directory")
    theirs = f"#hall:{policy.name}"
    lead = {}
    policy.routes.append((re.compile(r"/_matrix/federation/v1/query/directory\?"), lambda handler, m: handler.answer(200, {"room_id": lead["to"], "servers": [policy.name]})))
    old = make_room("11", room_alias_name="hall", visibility="public")
    ours = state(old, "m.room.canonical_alias")[1]["alias"]
    second = ours.replace("#hall", "#second")
    st, r = hs.req("PUT", f"{API}/directory/room/{q(second)}", {"room_id": old}, a)
    assert st == 200, r
    lead["to"] = old
    put_state(old, "m.room.canonical_alias", "", {"alias": ours, "alt_aliases": [theirs, second]})
    st, r = upgrade(old, "12")
    assert st == 200, r
    new = r["replacement_room"]
    leads = [hs.req("GET", f"{API}/directory/room/{q(alias)}", None, a)[1].get("room_id") for alias in (ours, second)]
    got = (state(new, "m.room.canonical_alias") or (None, None))[1]
    check(leads == [new, new] and got == {"alias": ours, "alt_aliases": [second]}, f"our aliases lead to the new room, and are its addresses ({got})")
    got = state(old, "m.room.canonical_alias")[1]
    check(got == {"alt_aliases": [theirs]}, f"that of another server still leads to the old room ({got})")
    st, r = hs.req("GET", API + "/publicRooms", None, a)
    listed = [e["room_id"] for e in r["chunk"]]
    check(new in listed and old not in listed, f"the new room is in the directory, and not the old one ({new in listed}, {old in listed})")
    old = make_room("11")
    lead["to"] = old
    put_state(old, "m.room.canonical_alias", "", {"alias": theirs})
    st, r = upgrade(old, "12")
    got = state(old, "m.room.canonical_alias")[1]
    check(st == 200 and got == {"alias": theirs} and state(r["replacement_room"], "m.room.canonical_alias") is None, f"nothing changes for a room with that one only ({got})")

    print("-- the user's notification choice")

    def rule(room, token, body=None, method="PUT"):
        st, r = hs.req(method, f"{API}/pushrules/global/room/{q(room)}", body, token)
        assert st == 200, r

    def rules(token):
        """{room: actions} of the user's rules for a room."""
        st, r = hs.req("GET", API + "/pushrules/", None, token)
        assert st == 200, r
        return {e["rule_id"]: e["actions"] for e in r["global"].get("room", [])}

    def rename(room, token, user, name):
        put_state(room, "m.room.member", user, {"membership": "join", "displayname": name}, token)

    old = make_room("11")
    for token in (a, b):
        rule(old, token, {"actions": []})
    assert hs.req("POST", f"{API}/rooms/{q(old)}/join", {}, b)[0] == 200
    st, r = upgrade(old, "11")
    assert st == 200, r
    new = r["replacement_room"]
    assert hs.req("POST", f"{API}/rooms/{q(new)}/join", {}, b)[0] == 200
    check([rules(token).get(new) for token in (a, b)] == [[], []], "a room that was muted is muted for who upgrades it and who follows")
    rule(new, a, {"actions": ["notify"]})
    rename(new, a, alice, "Alice here")
    check(rules(a).get(new) == ["notify"], f"another name in the new room does not bring that back over a new choice ({rules(a).get(new)})")
    rule(new, b, method="DELETE")
    rename(new, b, bob, "Bob here")
    check(new not in rules(b), f"nor when the choice was to have none ({rules(b).get(new)})")
    rule(new, b, {"actions": ["notify"]})
    for what in ("leave", "join"):
        assert hs.req("POST", f"{API}/rooms/{q(new)}/{what}", {}, b)[0] == 200
    check(rules(b).get(new) == ["notify"], f"nor does leaving and coming back ({rules(b).get(new)})")


if __name__ == "__main__":
    run_lab(["policy"], scenario)
