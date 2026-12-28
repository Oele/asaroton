#!/usr/bin/env python3
"""What an administrator sets for an account, and an empty name.

  * an empty display name or address of a picture is none, in the profile and in the rooms, whoever
    sets it: the user, an administrator, an external authentication service, a registration;
  * the settings of an account that an administrator sends are checked before any of them is carried
    out: a name that is no text, a profile that becomes too large or the role of administrator for a
    deactivated account is 400, and the account is as it was. A name and a picture together are one
    event in a room;
  * an administrator who joins somebody to a room that asks for an invitation invites them, if they
    are in the room and can. Nobody is invited who can come in without it, and who refuses or
    ignores the invitation is not joined;
  * the ID of a device has at most 255 bytes, also from an administrator and from an external
    authentication service, and one that is too long takes no other device away.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/accountsettingstest.py [--keep]
"""
from urllib.parse import quote

from fedlab import SERVER_NAME, check, query, run_lab
from roomadminfedtest import admin, ok

API = "/_matrix/client/v3"
FIELDS = "/_matrix/client/unstable/uk.tcpip.msc4133"
ADMIN = "/_synapse/admin"
MAS = '[mas]\nenabled = true\nendpoint = "http://127.0.0.1:9"\nsecret = "provisioning"\n'
PICTURE = "mxc://media.test/picture"


def run(hs, peers):
    operator, access = admin(hs)
    alice, a = hs.register("alice")
    room = ok(hs, "POST", API + "/createRoom", {}, a)["room_id"]

    def put(user, body):
        return hs.req("PUT", f"{ADMIN}/v2/users/{quote(user)}", body, access)

    def account(user):
        found = ok(hs, "GET", f"{ADMIN}/v2/users/{quote(user)}", token=access)
        return {key: value for key, value in found.items() if key != "last_seen_ts"}

    def shown(token=a, user=alice, where=room):
        """The name and the picture in the profile, and those in a room."""
        profile = ok(hs, "GET", f"{API}/profile/{quote(user)}", token=token)
        member = ok(hs, "GET", f"{API}/rooms/{quote(where)}/state/m.room.member/{quote(user)}", token=token)
        return [place.get(key, "none") for place in (profile, member) for key in ("displayname", "avatar_url")]

    def events():
        return len(query(f"SELECT event_id FROM events WHERE room_id = '{room}' AND event_type = 'm.room.member'"))

    print("-- an empty name or picture")
    at = f"/profile/{quote(alice)}/"
    for what, method, paths, token in (
        ("the user", "PUT", [API + at + "displayname", API + at + "avatar_url"], a),
        ("the user, as a field of the profile", "PUT", [FIELDS + at + "displayname", FIELDS + at + "avatar_url"], a),
        ("an administrator", "PUT", [f"{ADMIN}/v2/users/{quote(alice)}"], access),
    ):
        before = events()
        st, _ = put(alice, {"displayname": "Alice", "avatar_url": PICTURE})
        assert st == 200 and shown() == ["Alice", PICTURE] * 2, (st, shown())
        together = events() - before
        for path in paths:
            keys = [key for key in ("displayname", "avatar_url") if path.endswith(key)] or ["displayname", "avatar_url"]
            ok(hs, method, path, {key: "" for key in keys}, token)
        check(shown() == ["none"] * 4, f"is none when it comes from {what} ({shown()})")
        check(together == 1, f"a name and a picture together are one event ({together})")
    nameless = f"@nameless:{SERVER_NAME}"
    st, made = put(nameless, {"password": "pwpwpwpw", "displayname": ""})
    check((st, made["displayname"]) == (201, None), f"an account can be made without a name ({st}, {made['displayname']})")

    print("-- the settings of an account")
    bob, b = hs.register("bob")
    closed, _ = hs.register("closed")
    ok(hs, "POST", f"{ADMIN}/v1/deactivate/{quote(closed)}", {}, access)
    ok(hs, "PUT", f"{API}/profile/{quote(bob)}/org.example.large", {"org.example.large": "x" * 65000}, b)
    for what, user, body in (
        ("a name that is a number", bob, {"displayname": 5}),
        ("a picture that is a list", bob, {"displayname": "New", "avatar_url": [PICTURE]}),
        ("a picture that is too long", bob, {"displayname": "New", "avatar_url": "mxc://media.test/" + "x" * 5000}),
        ("a name for which the profile has no room", bob, {"displayname": "é" * 512}),
        ("the role together with a deactivation", bob, {"displayname": "New", "admin": True, "deactivated": True}),
        ("the role for a deactivated account", closed, {"displayname": "New", "admin": True}),
    ):
        before = account(user)
        st, r = put(user, {"user_type": "bot", "locked": True, "password": "newnewnew", **body} if user == bob else {"user_type": "bot", **body})
        check(st == 400 and account(user) == before, f"{what}: refused, and nothing is changed ({st}, {r.get('error')})")
    never = f"@never:{SERVER_NAME}"
    st, _ = put(never, {"admin": True, "deactivated": True})
    check((st, hs.req("GET", f"{ADMIN}/v2/users/{quote(never)}", None, access)[0]) == (400, 404), f"nor is an account made ({st})")
    st, r = put(closed, {"admin": True, "deactivated": False})
    check((st, r["admin"], r["deactivated"]) == (200, True, False), f"it gets the role when it is given back in the same request ({st})")
    ok(hs, "POST", f"{ADMIN}/v1/deactivate/{quote(closed)}", {}, access)
    st, r = put(closed, {"admin": True, "user_type": "bot"})
    check((st, r["user_type"]) == (200, "bot"), f"one that has it can be sent with it ({st})")

    print("-- a join by an administrator")
    users = {name: hs.register(name) for name in ("carol", "dave", "erin", "frank", "grace", "heidi")}

    def make(token, rule="invite", invite=(), allow=None):
        state = [{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": rule, **({"allow": [{"type": "m.room_membership", "room_id": allow}]} if allow else {})}}]
        return ok(hs, "POST", API + "/createRoom", {"room_version": "11", "initial_state": state, "invite": list(invite), "power_level_content_override": {"invite": 50}}, token)["room_id"]

    def joined(where, name):
        """The answer, and what the user has been in the room so far, with who made them that."""
        user = users[name][0]
        st, _ = hs.req("POST", f"{ADMIN}/v1/join/{quote(where)}", {"user_id": user}, access)
        found = ok(hs, "GET", f"{ADMIN}/v1/rooms/{quote(where)}/messages?dir=b&limit=100", token=access)["chunk"]
        return st, [(e["content"]["membership"], e["sender"] == operator) for e in reversed(found) if e["type"] == "m.room.member" and e["state_key"] == user]

    invited = (200, [("invite", True), ("join", False)])
    mine = make(access)
    got = joined(mine, "carol")
    check(got == invited, f"they are invited in the administrator's name, and are in the room ({got})")
    got = joined(mine, "carol")
    check(got == invited, f"a second time changes nothing ({got})")
    got = joined(make(access, "knock"), "carol")
    check(got == invited, f"the same where one can knock ({got})")
    members = make(access, "restricted", allow=mine)
    got = joined(members, "carol")
    check(got == (200, [("join", False)]), f"nobody is invited who can come in without it ({got})")
    got = joined(members, "dave")
    check(got == invited, f"but the others of a restricted room are ({got})")
    got = joined(make(access, "public"), "carol")
    check(got == (200, [("join", False)]), f"nor is anybody in a public room ({got})")
    got = joined(make(a), "carol")
    check(got == (403, []), f"not when the administrator is not in the room ({got})")
    theirs = make(a, invite=[operator])
    ok(hs, "POST", f"{API}/join/{quote(theirs)}", {}, access)
    got = joined(theirs, "carol")
    check(got == (403, []), f"nor when they cannot invite ({got})")
    for name, what, rules in (("erin", "refuses", {"blocked_users": [operator]}), ("frank", "ignores", {"ignored_users": [operator]})):
        user, token = users[name]
        ok(hs, "PUT", f"{API}/user/{quote(user)}/account_data/org.matrix.msc4155.invite_permission_config", rules, token)
        got = joined(mine, name)
        check(got == (403, []), f"who {what} the invitation is not joined ({got})")
    ok(hs, "POST", f"{API}/rooms/{quote(mine)}/ban", {"user_id": users["grace"][0]}, access)
    got = joined(mine, "grace")
    check(got == (403, [("ban", True)]), f"nor is who is banned ({got})")

    print("-- the ID of a device")
    path = f"{ADMIN}/v2/users/{quote(users['heidi'][0])}/devices"
    got = [hs.req("POST", path, {"device_id": "D" * size}, access)[0] for size in (255, 256)]
    check(got == [201, 400], f"an administrator makes one of 255 bytes, and none that is longer ({got})")
    devices = {d["device_id"] for d in ok(hs, "GET", path, token=access)["devices"]}

    hs.stop()
    hs.extra_config += MAS
    hs.start()

    def mas(what, body, method="POST"):
        return hs.req(method, f"/_synapse/mas/{what}", body, "provisioning")

    st = [mas("sync_devices", {"localpart": "heidi", "devices": ["NEW", "D" * 256]})[0], mas("upsert_device", {"localpart": "heidi", "device_id": "D" * 256})[0]]
    left = {device for device, in query(f"SELECT device_id FROM devices WHERE user_id = '{users['heidi'][0]}'")}
    check(st == [400, 400] and left == devices, f"nor does an external authentication service, and the others stay ({st}, {len(left)} of {len(devices)})")

    def name(localpart):
        return mas(f"query_user?localpart={localpart}", None, "GET")[1]["display_name"]

    st = [mas("provision_user", {"localpart": "new", "set_displayname": ""})[0], mas("provision_user", {"localpart": "carol", "set_displayname": ""})[0]]
    check(st == [201, 200] and [name("new"), name("carol")] == ["new", None],
          f"an empty name from it is none: a new account has that of its ID ({st}, {name('new')}, {name('carol')})")


if __name__ == "__main__":
    run_lab(["mock"], run)
