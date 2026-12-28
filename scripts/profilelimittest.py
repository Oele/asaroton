#!/usr/bin/env python3
"""How long a display name and the address of a profile picture can be, and how large a profile.

A name has at most 512 characters, an address 1024 bytes, a whole profile less than 64 KiB. The lab: a homeserver with an application
service, and later with an external authentication service.

  * as long as that is taken, whole, and stands in the rooms; one longer is 400 `M_PROFILE_TOO_LARGE`
    and changes nothing, at every path that sets one: for a client, an application service, an
    administrator who makes or changes an account, a registration with the shared secret, and the
    authentication service;
  * an account can have had a longer name before there was a limit. Then its first 512 characters
    count, and an address that is too long is none: in the profile, the user directory and the
    rooms. The account can go on: it makes a room, joins one and can be invited;
  * a profile counts as it is after the change, with name and picture: a large field can take the
    place of another. Too large is 400 `M_PROFILE_TOO_LARGE`, a field with a name of over 255 bytes
    400 `M_KEY_TOO_LARGE`, and a body without the field 400 `M_MISSING_PARAM`;
  * the server does not read more than that of such a name to know who is in the open rooms.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/profilelimittest.py [--keep]     (--keep leaves the work directory and database)
"""
import atexit, hmac, json, os, shutil, sys, tempfile
from urllib.parse import quote

from fedlab import BACKEND, SERVER_NAME, SHARED_SECRET, base, changed, check, run_lab, wait_for
from roomadminfedtest import admin, ok

API = "/_matrix/client/v3"
ADMIN = "/_synapse/admin"
NAME = "É" * 512
PICTURE = "mxc://" + "a" * 1018
LARGE = 5_000_000
ROOMS = 60
SERVICE = "as-token-of-the-service"

REG_DIR = tempfile.mkdtemp(prefix="fedlab-profile-")
if "--keep" not in sys.argv:
    atexit.register(shutil.rmtree, REG_DIR, True)
with open(os.path.join(REG_DIR, "service.yaml"), "w") as f:
    json.dump({"id": "service", "url": None, "as_token": SERVICE, "hs_token": "hs-token-of-the-service",
               "sender_localpart": "servicebot", "namespaces": {"users": [{"exclusive": True, "regex": "@service_.*"}]}}, f)


def refused(answer):
    return (answer[0], answer[1].get("errcode")) == (400, "M_PROFILE_TOO_LARGE")


def told(answer):
    return f"({answer[0]}, {answer[1].get('errcode')})"


def repeated(text, times):
    """SQL for a text that is too long for a command line."""
    return f"replace(hex(zeroblob({times})), '00', '{text}')" if BACKEND == "sqlite" else f"repeat('{text}', {times})"


def peak(hs):
    """The most memory that the server has had, in MB."""
    with open(f"/proc/{hs.proc.pid}/status") as f:
        return next(int(line.split()[1]) for line in f if line.startswith("VmHWM")) // 1024


def run(hs, peers):
    _, access = admin(hs)
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    room = ok(hs, "POST", API + "/createRoom", {"preset": "public_chat"}, a)["room_id"]

    def path(user, field=""):
        return f"{API}/profile/{quote(user)}{field and '/' + field}"

    def in_room(user=alice, where=room, token=a):
        return hs.req("GET", f"{API}/rooms/{quote(where)}/state/m.room.member/{quote(user)}", None, token)[1]

    print("-- clients")
    for field, value in (("displayname", NAME), ("avatar_url", PICTURE)):
        ok(hs, "PUT", path(alice, field), {field: value}, a)
        got = ok(hs, "GET", path(alice, field), token=b).get(field), in_room().get(field)
        check(got == (value, value), f"{field}: the longest there can be is taken whole, and stands in the room")
        for where in (path(alice, field), path(alice, field).replace("v3", "r0", 1),
                      f"/_matrix/client/unstable/uk.tcpip.msc4133/profile/{quote(alice)}/{field}"):
            answer = hs.req("PUT", where, {field: value + "x"}, a)
            check(refused(answer), f"{field}: one longer is refused at {where.split('/profile/')[0]} {told(answer)}")
        got = ok(hs, "GET", path(alice, field), token=b).get(field), in_room().get(field)
        check(got == (value, value), f"{field}: and nothing is changed")

    print("-- the whole profile")
    fay, f = hs.register("fay")

    def put(field, value, body=None):
        return hs.req("PUT", path(fay, field), {field: value} if body is None else body, f)

    def size(**fields):
        return len(json.dumps(fields, ensure_ascii=False, separators=(",", ":")).encode())

    ok(hs, "PUT", path(fay, "displayname"), {"displayname": NAME}, f)
    ok(hs, "PUT", path(fay, "avatar_url"), {"avatar_url": PICTURE}, f)
    room_left = 65535 - size(displayname=NAME, avatar_url=PICTURE, large="")
    got = [put("large", letter * room_left) for letter in "ab"]
    check([st for st, _ in got] == [200, 200], f"a large field takes the place of another ({[told(a) for a in got]})")
    answer = put("large", "c" * (room_left + 1))
    check(refused(answer), f"64 KiB with name and picture is too much {told(answer)}")
    answer = put("small", "")
    check(refused(answer), f"and so is one more field {told(answer)}")
    check(ok(hs, "GET", path(fay), token=b) == {"displayname": NAME, "avatar_url": PICTURE, "large": "b" * room_left}, "nothing is changed by those")
    got = [put("displayname", "Fay"), put("small", "")]
    check([st for st, _ in got] == [200, 200], f"with a shorter name there is room ({[told(a) for a in got]})")
    answer = put("displayname", NAME)
    check(refused(answer), f"and then not for the longer one {told(answer)}")
    answer = put("small", "", {"small": "", "more": "x" * 70_000})
    check(refused(answer), f"a body of over 64 KiB is too large {told(answer)}")
    ok(hs, "DELETE", path(fay, "large"), token=f)
    got = [told(put("k" * n, 1)) for n in (255, 256)]
    check(got == ["(200, None)", "(400, M_KEY_TOO_LARGE)"], f"the name of a field has at most 255 bytes ({got})")
    answer = put("small", "", {"other": 1})
    check(told(answer) == "(400, M_MISSING_PARAM)", f"the body has to have the field {told(answer)}")

    print("-- an application service")
    ghost = f"@service_ghost:{SERVER_NAME}"
    answer = hs.req("PUT", f"{path(ghost, 'displayname')}?user_id={quote(ghost)}", {"displayname": NAME + "x"}, SERVICE)
    check(refused(answer), f"one longer is refused for its users too {told(answer)}")

    print("-- an administrator")
    for name, given in (("displayname", NAME + "x"), ("avatar_url", PICTURE + "x")):
        new = f"@new_{name}:{SERVER_NAME}"
        answer = hs.req("PUT", f"{ADMIN}/v2/users/{quote(new)}", {"password": "pwpwpwpw", name: given}, access)
        there = hs.req("GET", f"{ADMIN}/v2/users/{quote(new)}", None, access)[0]
        check(refused(answer) and there == 404, f"{name}: one longer is refused, and no account is made {told(answer)}, then {there}")
        answer = hs.req("PUT", f"{ADMIN}/v2/users/{quote(bob)}", {"admin": True, name: given}, access)
        role = ok(hs, "GET", f"{ADMIN}/v1/users/{quote(bob)}/admin", token=access)["admin"]
        check(refused(answer) and not role, f"{name}: nor is anything of an account changed {told(answer)}")
    nonce = ok(hs, "GET", f"{ADMIN}/v1/register")["nonce"]
    mac = hmac.new(SHARED_SECRET.encode(), "\0".join([nonce, "cas", "pwpwpwpw", "notadmin"]).encode(), "sha1").hexdigest()
    answer = hs.req("POST", f"{ADMIN}/v1/register", {"nonce": nonce, "username": "cas", "password": "pwpwpwpw", "displayname": NAME + "x", "mac": mac})
    check(refused(answer), f"nor is an account made with the shared secret {told(answer)}")

    print("-- a longer one from before")
    eve, e = hs.register("eve")
    for n in range(ROOMS):
        ok(hs, "POST", API + "/createRoom", {"preset": "public_chat", "name": f"room {n}"}, e)
    read = "the members of the open rooms are read"

    def restart():
        hs.stop()
        before = len(hs.log_lines(read))
        hs.start()
        assert wait_for(lambda: len(hs.log_lines(read)) > before, 60), "the open rooms are not read"
        return peak(hs)

    small = restart()
    hs.stop()
    large = f"display_name = {repeated('Eve', LARGE // 3)}, avatar_url = {repeated('mxc:/', LARGE // 5)}"
    assert changed(f"UPDATE {base('users')} SET {large} WHERE user_id = '{eve}'") == 1
    name = ("Eve" * 171)[:512]
    took = restart() - small
    check(took < 100, f"the members of {ROOMS} rooms with it are read at the start in some memory ({took} MB more)")
    began = peak(hs)
    found = ok(hs, "POST", API + "/user_directory/search", {"search_term": "eveeve"}, b)["results"]
    check(found == [{"user_id": eve, "display_name": name}], f"the user directory finds it by its beginning, and shows that ({len(found)} found)")
    took = peak(hs) - began
    check(took < 100, f"which takes no more memory ({took} MB)")
    got = ok(hs, "GET", path(eve), token=b)
    check(got == {"displayname": name}, f"so does the profile ({ {key: len(value) for key, value in got.items()} })")
    listed = ok(hs, "GET", f"{ADMIN}/v2/users?name=eve", token=access)["users"]
    check([(u["displayname"], u["avatar_url"]) for u in listed] == [(name, None)], "and the administrator's list")
    answer = hs.req("POST", f"{API}/join/{quote(room)}", {}, e)
    check(answer[0] == 200 and in_room(eve).get("displayname") == name, f"it can join a room, with that name {told(answer)}")
    answer = hs.req("POST", API + "/createRoom", {}, e)
    check(answer[0] == 200, f"and make one {told(answer)}")
    own = ok(hs, "POST", API + "/createRoom", {}, b)["room_id"]
    answer = hs.req("POST", f"{API}/rooms/{quote(own)}/invite", {"user_id": eve}, b)
    check(answer[0] == 200 and in_room(eve, own, b).get("displayname") == name, f"and be invited {told(answer)}")
    ok(hs, "PUT", path(eve, "displayname"), {"displayname": "Eve"}, e)
    ok(hs, "PUT", path(eve, "avatar_url"), {"avatar_url": "mxc://a/b"}, e)
    got = ok(hs, "GET", path(eve), token=b), in_room(eve, own, b).get("membership")
    check(got == ({"displayname": "Eve", "avatar_url": "mxc://a/b"}, "invite"), "a new name and picture take their place")

    print("-- an external authentication service")
    hs.stop()
    hs.extra_config += '\n[mas]\nenabled = true\nendpoint = "http://127.0.0.1:9"\nsecret = "provisioning"\n'
    hs.start()

    def mas(what, body):
        return hs.req("POST", f"/_synapse/mas/{what}", body, "provisioning")

    def there(who):
        st, r = hs.req("GET", f"/_synapse/mas/query_user?localpart={who}", None, "provisioning")
        return (r["display_name"], r["avatar_url"]) if st == 200 else st

    for body in ({"set_displayname": NAME + "x"}, {"set_displayname": "Dan", "set_avatar_url": PICTURE + "x"}):
        answer = mas("provision_user", {"localpart": "dan", **body})
        check(refused(answer) and there("dan") == 404, f"no account is made with one longer ({[*body][-1]}) {told(answer)}")
        answer = mas("provision_user", {"localpart": "bob", **body})
        check(refused(answer) and there("bob") == ("bob", None), f"nor is one changed {told(answer)}")
    answer = mas("set_displayname", {"localpart": "bob", "displayname": NAME + "x"})
    check(refused(answer), f"nor by set_displayname {told(answer)}")
    answer = mas("provision_user", {"localpart": "dan", "set_displayname": NAME, "set_avatar_url": PICTURE})
    check(answer[0] == 201 and there("dan") == (NAME, PICTURE), f"the longest there can be is taken {told(answer)}")


if __name__ == "__main__":
    run_lab(["mock"], run, extra_config=f'[appservices]\nregistration_dir = "{REG_DIR}"\n')
