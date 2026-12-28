#!/usr/bin/env python3
"""Server notices reach every user, and the answer says so only when they do.

  * who refuses all invitations, or has them ignored, or has the account of the notices on a list of
    those, is invited to the room for notices: it is in their syncs, old and new. The next notice
    comes in that room, and no other room is made. Invitations of others stay as they have set;
  * who has the account of the notices on the list of users they ignore gets them all the same: in the
    syncs, the history, a search, the list of notifications, the counts and as a push notification;
  * so does the alert about a report reach an administrator who has set that;
  * a notice to an account that is not there or is deactivated is an error, and makes no room;
  * to give somebody the power in a room to which they have to be invited first is an error too when
    they ignore that, and nothing is granted.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/noticereachtest.py [--keep]
"""
from urllib.parse import quote

from fedlab import check, query, run_lab, wait_for
from ignorereadtest import wait_push, with_gateway
from roomadminfedtest import admin, ok, promote_path

API = "/_matrix/client/v3"
ADMIN = "/_synapse/admin"
BLOCK = "m.invite_permission_config"
RULES = "org.matrix.msc4155.invite_permission_config"
IGNORED = "m.ignored_user_list"


def run(hs, peers):
    with_gateway(hs, exercise)


def exercise(hs, port, pushed, arrived):
    operator, access = admin(hs)
    notices = f"@server:{hs.name}"
    settings = {
        "blocks": (BLOCK, {"default_action": "block"}),
        "refuses": (RULES, {"blocked_users": [notices]}),
        "ignores": (RULES, {"ignored_users": ["*"]}),
        "sender": (IGNORED, {"ignored_users": {notices: {}}}),
    }
    people = {name: hs.register(name) for name in (*settings, "plain", "gone", "reader", "bob")}

    def at(room):
        return f"{API}/rooms/{quote(room, safe='')}"

    def choose(user, token, setting):
        ok(hs, "PUT", f"{API}/user/{quote(user)}/account_data/{setting[0]}", setting[1], token)

    def notice(user, body):
        return hs.req("POST", f"{ADMIN}/v1/send_server_notice", {"user_id": user, "content": {"msgtype": "m.text", "body": body}}, access)

    def invitations(token):
        return set(ok(hs, "GET", API + "/sync?timeout=0", token=token).get("rooms", {}).get("invite", {}))

    def lists(token):
        """What the newer syncs show."""
        old = {"lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 1, "required_state": []}}}
        new = {"conn_id": "a", "lists": {"all": {"range": [0, 9], "timeline_limit": 1, "required_state": {"include": []}}}}
        return [set(ok(hs, "POST", path, body, token).get("rooms", {})) for path, body in
                (("/_matrix/client/unstable/org.matrix.simplified_msc3575/sync", old), ("/_matrix/client/v4/sync", new))]

    def made():
        return int(query(f"SELECT COUNT(*) FROM rooms WHERE creator = '{notices}'")[0][0])

    for name, setting in settings.items():
        choose(*people[name], setting)

    print("-- readers")
    for name in (*settings, "plain"):
        user, token = people[name]
        before = made()
        first, second = notice(user, "first"), notice(user, "second")
        rooms = invitations(token)
        check((first[0], second[0], len(rooms), made() - before) == (200, 200, 1, 1),
              f"{name}: is invited to one room, for two notices ({first[0]}, {second[0]}, {len(rooms)} invitations, {made() - before} rooms made)")
        check(lists(token) == [rooms, rooms], f"{name}: which the newer syncs show too")
        if not rooms:
            continue
        room = rooms.pop()
        ok(hs, "POST", at(room) + "/join", {}, token)
        got = [e["content"].get("body") for e in ok(hs, "GET", at(room) + "/messages?dir=f&limit=50", token=token)["chunk"]]
        check([body for body in got if body] == ["first", "second"], f"{name}: both are there")
        ok(hs, "POST", at(room) + "/leave", {}, token)
        st, _ = notice(user, "third")
        check(st == 200 and invitations(token) == {room} and made() - before == 1, f"{name}: who left is invited again ({st})")

    print("-- a reader who ignores the account of the notices, and somebody else")
    user, token = people["reader"]
    bob, b = people["bob"]
    choose(user, token, (IGNORED, {"ignored_users": {notices: {}, bob: {}}}))
    ok(hs, "POST", API + "/pushers/set", {"kind": "http", "app_id": "test.notices", "pushkey": "reader", "lang": "en", "app_display_name": "Test",
                                          "device_display_name": "Phone", "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"}}, token)
    chat = ok(hs, "POST", API + "/createRoom", {"preset": "trusted_private_chat", "invite": [bob]}, token)["room_id"]
    ok(hs, "POST", at(chat) + "/join", {}, b)
    notice(user, "read this first")
    room = invitations(token).pop()
    ok(hs, "POST", at(room) + "/join", {}, token)
    ignored = ok(hs, "PUT", at(chat) + "/send/m.room.message/1", {"msgtype": "m.text", "body": "read this from bob"}, b)["event_id"]
    event = notice(user, "read this now")[1]["event_id"]
    push = wait_push(pushed, arrived, event)
    check(push["sender"] == notices and ignored not in pushed, f"is told of the notice by a push notification, with {push['counts']['unread']} unread, and not of what else they ignore")
    synced = ok(hs, "GET", API + "/sync?timeout=0", token=token)["rooms"]["join"]
    bodies = {name: [e["content"].get("body") for e in synced[r]["timeline"]["events"] if e["type"] == "m.room.message"] for name, r in (("notices", room), ("bob", chat))}
    check(bodies == {"notices": ["read this first", "read this now"], "bob": []}, f"has it in sync ({bodies})")
    unread = {name: synced[r]["unread_notifications"]["notification_count"] for name, r in (("notices", room), ("bob", chat))}
    check(unread["notices"] >= 1 and unread["bob"] == 0, f"and in the counts ({unread})")
    body = {"room_subscriptions": {r: {"timeline_limit": 10, "required_state": []} for r in (room, chat)}}
    newer = ok(hs, "POST", "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync", body, token)["rooms"]
    got = [[e["content"]["body"] for e in newer[r]["timeline"] if e["type"] == "m.room.message"] for r in (room, chat)]
    check(got == [["read this first", "read this now"], []] and newer[room]["notification_count"] == unread["notices"], f"and in the newer sync, with its count ({got}, {newer[room]['notification_count']})")
    found = ok(hs, "POST", API + "/search", {"search_categories": {"room_events": {"search_term": "read"}}}, token)["search_categories"]["room_events"]["results"]
    check({r["result"]["content"]["body"] for r in found} == {"read this first", "read this now"}, f"finds both ({len(found)} found)")
    listed = [n["event"]["event_id"] for n in ok(hs, "GET", API + "/notifications", token=token)["notifications"]]
    check(event in listed and ignored not in listed, f"and has it in the list of notifications ({len(listed)})")
    check(ok(hs, "GET", at(room) + f"/event/{quote(event)}", token=token)["sender"] == notices, "and can open it")

    print("-- invitations of others")
    _, plain = people["plain"]
    own = ok(hs, "POST", API + "/createRoom", {"preset": "private_chat"}, plain)["room_id"]
    for name, status in (("blocks", 403), ("ignores", 200)):
        user, token = people[name]
        before = invitations(token)
        st, _ = hs.req("POST", at(own) + "/invite", {"user_id": user}, plain)
        check(st == status and invitations(token) == before, f"{name}: stay as they were ({st})")

    print("-- nobody to invite")
    before = made()
    user, token = people["gone"]
    ok(hs, "POST", f"{ADMIN}/v1/deactivate/{quote(user)}", {}, access)
    st, r = notice(user, "to nobody")
    check(st == 400, f"a deactivated account gets none ({st}, {r.get('errcode')})")
    st, r = notice(f"@nobody:{hs.name}", "to nobody")
    check(st == 404, f"nor does an account that is not there ({st}, {r.get('errcode')})")
    check(made() == before, f"no room is made for that ({made() - before})")

    print("-- the power in a room")
    levels = lambda: ok(hs, "GET", at(own) + "/state/m.room.power_levels/", token=plain).get("users", {})
    before = levels()
    ignoring = people["ignores"][0]
    st, r = hs.req("POST", promote_path(own), {"user_id": ignoring}, access)
    check(st == 403 and levels() == before, f"is not given to who ignores the invitation ({st}, {r.get('error')})")
    st, r = hs.req("POST", promote_path(own), {"user_id": operator}, access)
    check(st == 200 and levels().get(operator) == 100 and own in invitations(access), f"and is to who can be invited ({st})")

    print("-- the alert about a report")
    choose(operator, access, settings["blocks"])
    ok(hs, "POST", f"{API}/users/{quote(ignoring)}/report", {"reason": "for the lab"}, plain)
    check(wait_for(lambda: invitations(access), 15, 0.25), "reaches an administrator who refuses all invitations")
    check(own not in invitations(access), "who does not see that of somebody else any more")


if __name__ == "__main__":
    run_lab(["mock"], run, extra_config="[server_notices]\nenabled = true\n", federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
