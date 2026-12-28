#!/usr/bin/env python3
"""The account that sends the server notices is the server's own.

  * it is there from the start on, and nobody gets it: a registration, an application service with
    the name in its namespace, an administrator, or an external authentication service. A token for
    it is none;
  * an administrator or an external authentication service cannot deactivate, lock, suspend or
    shadow-ban it, nor make it an administrator. What an earlier version let them do can be undone;
  * another name in the configuration is its name from the next start on, in its rooms too. The
    rooms keep theirs;
  * a name that belongs to somebody stays theirs. Then the log has an ERROR line at the start, a
    notice is refused, and all else goes on;
  * the account that an earlier version made, without a mark, is recognised, and its notices go on
    in the same rooms. An account that somebody has or had is not taken for it: one with a password,
    with settings, or in a room of somebody else; nor is one that never sent a notice.

With `--upgrade-from BINARY` it looks at the last of these only, with accounts that a server of that
(older) build made and sent notices from: this build recognises them as it signs people in itself,
through its own OAuth 2.0 server, and through an external authentication service.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/noticeaccounttest.py [--keep] [--upgrade-from BINARY]
"""
import atexit, hmac, json, os, shutil, sys, tempfile
from urllib.parse import quote

from fedlab import Peer, SERVER_NAME, SHARED_SECRET, base, changed, check, failures, query, run_lab, single_server, wait_for
from roomadminfedtest import admin, ok

API = "/_matrix/client/v3"
ADMIN = "/_synapse/admin"
MARK = "io.asaroton.internal.notices"
SERVICE = "as-token-of-the-service"
MAS = '[mas]\nenabled = true\nendpoint = "http://127.0.0.1:9"\nsecret = "provisioning"\n'
OAUTH = "[oauth]\nenabled = true\n"
OLDER = sys.argv[sys.argv.index("--upgrade-from") + 1] if "--upgrade-from" in sys.argv else None

REG_DIR = tempfile.mkdtemp(prefix="fedlab-notices-")
if "--keep" not in sys.argv:
    atexit.register(shutil.rmtree, REG_DIR, True)
with open(os.path.join(REG_DIR, "service.yaml"), "w") as f:
    json.dump({"id": "service", "url": None, "as_token": SERVICE, "hs_token": "hs-token-of-the-service",
               "sender_localpart": "servicebot", "namespaces": {"users": [{"exclusive": False, "regex": "@.*"}]}}, f)
SERVICES = f'[appservices]\nregistration_dir = "{REG_DIR}"\n'


def user(name):
    return f"@{name}:{SERVER_NAME}"


def told(answer):
    return f"({answer[0]}, {answer[1].get('errcode')})"


def start(hs, name, extra="", binary=None):
    """Starts with this account for the notices: whether the log says that it cannot be."""
    before = len(hs.log_lines("no server notices are sent")) if os.path.exists(hs.log) else 0
    hs.extra_config = f'{SERVICES}[server_notices]\nenabled = true\nuser_localpart = "{name}"\n{extra}'
    hs.start(binary=binary)
    said = hs.log_lines("no server notices are sent")[before:]
    assert all(" ERROR " in line and user(name) in line for line in said), said
    return len(said) == 1


def mark(name):
    rows = query(f"SELECT appservice_id FROM users WHERE user_id = '{user(name)}'")
    return rows[0][0] if rows else None


def send(hs, reader, body, access):
    return hs.req("POST", f"{ADMIN}/v1/send_server_notice", {"user_id": reader, "content": {"msgtype": "m.text", "body": body}}, access)


def upgrade(hs):
    ways = {"signs": ("the server's own sign-in", ""), "oauth": ("the server's OAuth 2.0 server", OAUTH), "mas": ("an external authentication service", MAS)}
    access, readers = None, {}

    def rooms(name):
        """The rooms that the one is in, and those that the other is invited to."""
        found = [ok(hs, "GET", API + "/sync?timeout=0", token=token).get("rooms", {}) for _, token in readers[name]]
        return list(found[0].get("join", {})), list(found[1].get("invite", {}))

    for name in ways:
        start(hs, name, binary=OLDER)
        access = access or admin(hs)[1]
        readers[name] = hs.register(f"{name}-joined"), hs.register(f"{name}-invited")
        for whom, _ in readers[name]:
            st, r = send(hs, whom, "before", access)
            assert st == 200, (name, whom, st, r)
        _, token = readers[name][0]
        invited = ok(hs, "GET", API + "/sync?timeout=0", token=token)["rooms"]["invite"]
        ok(hs, "POST", f"{API}/join/{quote(list(invited)[0])}", {}, token)
        hs.stop()

    for name, (what, extra) in ways.items():
        print(f"-- with {what}")
        assert mark(name) != MARK
        check(not start(hs, name, extra) and mark(name) == MARK, f"the account that the older build made is recognised ({mark(name)})")
        if extra == MAS:
            # It knows the tokens from here on: without it the server's own are good again.
            hs.stop()
            check(not start(hs, name) and mark(name) == MARK, "and stays the server's own")
        before = rooms(name)
        assert [len(part) for part in before] == [1, 1], before
        answers = [send(hs, whom, "after", access)[0] for whom, _ in readers[name]]
        check(answers == [200, 200] and rooms(name) == before, f"its notices go on in the same rooms ({answers})")
        hs.stop()


def run(hs, peers):
    _, access = admin(hs)
    reader, token = hs.register("reader")
    _, mine = hs.register("server")

    def restart(name, extra="", unmarked=False):
        """Starts again with this account for the notices: whether the log says that it cannot be."""
        hs.stop()
        if unmarked:
            # As an earlier version left it: it kept no notes in the settings either.
            changed(f"DELETE FROM {base('account_data')} WHERE user_id = '{user(name)}'")
            assert changed(f"UPDATE {base('users')} SET appservice_id = NULL WHERE user_id = '{user(name)}'") == 1
        return start(hs, name, extra)

    def notice(body):
        return send(hs, reader, body, access)

    def invitations():
        return set(ok(hs, "GET", API + "/sync?timeout=0", token=token).get("rooms", {}).get("invite", {}))

    print("-- a name that somebody has")
    check(restart("server"), "the log says so, and the server starts")
    answer = notice("for the reader only")
    check(answer[0] == 400 and not invitations(), f"no notice is sent {told(answer)}")
    st, r = hs.req("GET", API + "/account/whoami", None, mine)
    check((st, r.get("user_id")) == (200, user("server")), f"the account stays theirs ({st})")

    print("-- a free name")
    check(not restart("news") and mark("news") == MARK, "the account is there from the start on")
    answer = hs.req("GET", API + "/register/available?username=news")
    check(told(answer) == "(400, M_USER_IN_USE)", f"the name is not free any more {told(answer)}")
    answer = hs.req("POST", API + "/register", {"username": "news", "password": "pwpwpwpw", "auth": {"type": "m.login.dummy"}})
    check(told(answer) == "(400, M_USER_IN_USE)", f"nobody registers it {told(answer)}")
    nonce = ok(hs, "GET", f"{ADMIN}/v1/register")["nonce"]
    mac = hmac.new(SHARED_SECRET.encode(), "\0".join([nonce, "news", "pwpwpwpw", "notadmin"]).encode(), "sha1").hexdigest()
    answer = hs.req("POST", f"{ADMIN}/v1/register", {"nonce": nonce, "username": "news", "password": "pwpwpwpw", "mac": mac})
    check(told(answer) == "(400, M_USER_IN_USE)", f"nor with the shared secret {told(answer)}")
    answer = hs.req("POST", API + "/register", {"username": "news", "type": "m.login.application_service"}, SERVICE)
    check(told(answer) == "(400, M_USER_IN_USE)", f"nor does an application service {told(answer)}")
    answer = hs.req("GET", f"{API}/sync?timeout=0&user_id={quote(user('news'))}", None, SERVICE)
    check(told(answer) == "(403, M_EXCLUSIVE)", f"which cannot act as it {told(answer)}")
    answer = hs.req("POST", API + "/login", {"type": "m.login.application_service", "identifier": {"type": "m.id.user", "user": "news"}}, SERVICE)
    check(told(answer) == "(403, M_EXCLUSIVE)", f"nor sign in to it {told(answer)}")
    for what, method, path, body in (
        ("password", "PUT", f"v2/users/{quote(user('news'))}", {"password": "pwpwpwpw"}),
        ("password by a reset", "POST", f"v1/reset_password/{quote(user('news'))}", {"new_password": "pwpwpwpw"}),
        ("device", "POST", f"v2/users/{quote(user('news'))}/devices", {"device_id": "NEW"}),
    ):
        answer = hs.req(method, f"{ADMIN}/{path}", body, access)
        check(answer[0] == 403, f"an administrator gives it no {what} {told(answer)}")
    answer = hs.req("POST", API + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "news"}, "password": "pwpwpwpw"})
    check(answer[0] == 403, f"nobody signs in to it {told(answer)}")
    # Nor is a token for it one, whoever made it.
    _, other = hs.register("other")
    for whose in (f"'{user('news')}'", "NULL"):
        assert changed(f"UPDATE {base('access_tokens')} SET puppets_user_id = {whose} WHERE token = '{other}'") == 1
        if whose != "NULL":
            answer = hs.req("GET", API + "/account/whoami", None, other)
            check(told(answer) == "(401, M_UNKNOWN_TOKEN)", f"a token for it is none {told(answer)}")

    st, first = notice("first")
    rooms = invitations()
    check(st == 200 and len(rooms) == 1, f"a notice arrives ({st}, {len(rooms)} invitations)")

    print("-- what is not done to it")
    news = quote(user("news"))
    settings = f"v2/users/{news}"

    def standing():
        account = ok(hs, "GET", f"{ADMIN}/{settings}", token=access)
        return [what for what in ("deactivated", "erased", "locked", "suspended", "shadow_banned", "admin") if account[what]], account["displayname"]

    answers = {}
    for what, method, path, body in (
        ("deactivated", "POST", f"{ADMIN}/v1/deactivate/{news}", {}),
        ("erased", "POST", f"{ADMIN}/v1/deactivate/{news}", {"erase": True}),
        ("deactivated by its settings", "PUT", f"{ADMIN}/{settings}", {"displayname": "Changed", "deactivated": True}),
        ("locked by its settings", "PUT", f"{ADMIN}/{settings}", {"displayname": "Changed", "locked": True}),
        ("suspended by its settings", "PUT", f"{ADMIN}/{settings}", {"displayname": "Changed", "suspended": True}),
        ("an administrator by its settings", "PUT", f"{ADMIN}/{settings}", {"displayname": "Changed", "admin": True}),
        ("an administrator", "PUT", f"{ADMIN}/v1/users/{news}/admin", {"admin": True}),
        ("suspended", "PUT", f"{ADMIN}/v1/suspend/{news}", {"suspend": True}),
        ("shadow-banned", "POST", f"{ADMIN}/v1/users/{news}/shadow_ban", {}),
        ("locked by a client", "PUT", f"/_matrix/client/v1/admin/lock/{news}", {"locked": True}),
        ("suspended by a client", "PUT", f"/_matrix/client/v1/admin/suspend/{news}", {"suspended": True}),
    ):
        answers[what] = hs.req(method, path, body, access)[0]
    check(set(answers.values()) == {403}, f"an administrator does nothing to it ({answers})")
    check(standing() == ([], "Server Notices"), f"it is as it was ({standing()})")
    # An earlier version let them.
    assert changed(f"UPDATE {base('users')} SET is_locked = TRUE, is_suspended = TRUE, is_deactivated = TRUE, is_admin = TRUE WHERE user_id = '{user('news')}'") == 1
    check(restart("news"), "one that was deactivated before sends none")
    answers = [hs.req("PUT", f"{ADMIN}/{settings}", {"deactivated": False, "locked": False, "suspended": False, "admin": False}, access)[0],
               hs.req("DELETE", f"{ADMIN}/v1/users/{news}/shadow_ban", None, access)[0]]
    check(answers == [200, 200] and standing() == ([], "Server Notices"), f"that can be undone ({answers}, {standing()})")

    print("-- another name for it")
    room = quote(next(iter(rooms)))

    def names():
        """Its name, its names in the room so far, and the name of the room."""
        state = ok(hs, "GET", f"{ADMIN}/v1/rooms/{room}/state", token=access)["state"]
        of = {(e["type"], e["state_key"]): e["content"] for e in state}
        events = query(f"SELECT event_id FROM events WHERE event_type = 'm.room.member' AND state_key = '{user('news')}'")
        return standing()[1], of[("m.room.member", user("news"))].get("displayname"), of[("m.room.name", "")]["name"], len(events)

    before = names()
    assert not restart("news", 'display_name = "News"\n')
    check(wait_for(lambda: names() == ("News", "News", before[2], before[3] + 1), 30), f"it has that after a start, and the rooms keep theirs ({before}, {names()})")
    assert not restart("news", 'display_name = "News"\n')
    st, r = notice("under another name")
    check(st == 200 and invitations() == rooms and names() == ("News", "News", before[2], before[3] + 1), f"once, and its notices come in the same room ({st}, {names()})")

    print("-- an account of an earlier version")
    check(not restart("news", unmarked=True) and mark("news") == MARK, "it is recognised")
    st, r = notice("second")
    check(st == 200 and invitations() == rooms, f"and its notices come in the same room ({st}, {len(invitations())} invitations)")
    check(not restart("news", OAUTH, unmarked=True) and mark("news") == MARK, "with the server's own OAuth 2.0 server too")
    check(not restart("news", MAS, unmarked=True) and mark("news") == MARK, "and with an external authentication service")
    for what, body in (("provision_user", {"localpart": "news", "set_displayname": "News"}),
                       ("upsert_device", {"localpart": "news", "device_id": "NEW"}),
                       ("sync_devices", {"localpart": "news", "devices": ["NEW"]}),
                       ("delete_user", {"localpart": "news", "erase": True})):
        answer = hs.req("POST", f"/_synapse/mas/{what}", body, "provisioning")
        check(answer[0] == 403, f"which neither gets nor closes it with {what} {told(answer)}")

    print("-- accounts that somebody has")
    check(restart("servicebot"), "the account of an application service is not taken")
    restart("news")
    for name in ("unused", "settings", "member"):
        assert hs.req("PUT", f"{ADMIN}/v2/users/{quote(user(name))}", {}, access)[0] == 201
    ok(hs, "PUT", f"{API}/user/{quote(user('settings'))}/account_data/m.direct?user_id={quote(user('settings'))}", {"@a:b.test": []}, SERVICE)
    room = ok(hs, "POST", API + "/createRoom", {"preset": "public_chat"}, token)["room_id"]
    ok(hs, "POST", f"{API}/join/{quote(room)}?user_id={quote(user('member'))}", {}, SERVICE)
    ok(hs, "POST", API + "/logout", {}, other)
    for name, what in (("other", "a password"), ("settings", "settings"), ("member", "a room of somebody else")):
        check(restart(name) and mark(name) != MARK, f"one with {what} is not taken")
    for how in ("", OAUTH, MAS):
        check(restart("unused", how) and mark("unused") != MARK, f"nor one that has nothing and never sent a notice {how.partition(chr(10))[0]}")


if __name__ == "__main__":
    if OLDER:
        with single_server([Peer("mock")], keep_on_failure=True) as server:
            upgrade(server)
        print("\nFAILED" if failures else "\nall passed")
        sys.exit(1 if failures else 0)
    run_lab(["mock"], run, extra_config=SERVICES)
