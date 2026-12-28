#!/usr/bin/env python3
"""An account that does not exist or is deactivated gets nothing from an administrator.

  * a join, a password, the administrator's role, a device, the power in a room: 404 for an account
    that is not there, 400 for a deactivated one, and nothing is changed or made;
  * the same for what an external authentication service sets: the account itself, its name, its
    devices. There an account that is not there is made by `provision_user`;
  * what a deactivated account still has can be taken away, and with `deactivated` set to false it
    gets a password in the same request.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/adminclosedaccounttest.py [--keep]
"""
from urllib.parse import quote

from fedlab import SERVER_NAME, check, run_lab
from roomadminfedtest import admin, ok, promote_path

API = "/_matrix/client/v3"
ADMIN = "/_synapse/admin"
MAS = '[mas]\nenabled = true\nendpoint = "http://127.0.0.1:9"\nsecret = "provisioning"\n'


def run(hs, peers):
    _, access = admin(hs)
    _, token = hs.register("alice")
    closed, _ = hs.register("closed")
    unknown = f"@unknown:{SERVER_NAME}"
    room = ok(hs, "POST", API + "/createRoom", {"preset": "public_chat"}, token)["room_id"]
    ok(hs, "POST", f"{ADMIN}/v1/deactivate/{quote(closed)}", {}, access)

    def login():
        return hs.req("POST", API + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": closed}, "password": "newnewnew"})[0]

    print("-- an administrator")
    for what, method, path, body in (
        ("a join", "POST", lambda user: f"v1/join/{quote(room)}", lambda user: {"user_id": user}),
        ("a password", "POST", lambda user: f"v1/reset_password/{quote(user)}", lambda user: {"new_password": "newnewnew"}),
        ("the role", "PUT", lambda user: f"v1/users/{quote(user)}/admin", lambda user: {"admin": True}),
        ("a device", "POST", lambda user: f"v2/users/{quote(user)}/devices", lambda user: {"device_id": "NEW"}),
        ("the power in a room", "POST", lambda user: promote_path(room).removeprefix(ADMIN + "/"), lambda user: {"user_id": user}),
    ):
        got = [hs.req(method, f"{ADMIN}/{path(user)}", body(user), access)[0] for user in (unknown, closed)]
        check(got == [404, 400], f"{what}: is refused for an account that is not there, and for a deactivated one ({got})")
    members = {e["state_key"] for e in ok(hs, "GET", f"{API}/rooms/{quote(room)}/members", token=token)["chunk"]}
    check(len(members) == 1, f"neither is in the room ({len(members)} members)")
    levels = ok(hs, "GET", f"{API}/rooms/{quote(room)}/state/m.room.power_levels/", token=token).get("users", {})
    check(not {unknown, closed} & {*levels}, "nor has any power there")
    st, r = hs.req("PUT", f"{ADMIN}/v2/users/{quote(closed)}", {"password": "newnewnew"}, access)
    check(st == 400, f"the settings of an account give a deactivated one no password ({st}, {r.get('error')})")
    account = ok(hs, "GET", f"{ADMIN}/v2/users/{quote(closed)}", token=access)
    devices = ok(hs, "GET", f"{ADMIN}/v2/users/{quote(closed)}/devices", token=access)["total"]
    check((account["deactivated"], account["admin"], devices, login()) == (True, False, 0, 403), f"it is as it was ({devices} devices)")
    st, _ = hs.req("PUT", f"{ADMIN}/v1/users/{quote(closed)}/admin", {"admin": False}, access)
    check(st == 200, f"the role can be taken from it ({st})")
    ok(hs, "PUT", f"{ADMIN}/v2/users/{quote(closed)}", {"password": "newnewnew", "deactivated": False}, access)
    check(login() == 200, "it comes back with a password in one request")
    ok(hs, "POST", f"{ADMIN}/v1/deactivate/{quote(closed)}", {}, access)

    print("-- an external authentication service")
    hs.stop()
    hs.extra_config += MAS
    hs.start()

    def mas(what, body):
        return hs.req("POST", f"/_synapse/mas/{what}", body, "provisioning")[0]

    for what, body in (("set_displayname", {"displayname": "New"}), ("upsert_device", {"device_id": "NEW"}), ("sync_devices", {"devices": ["NEW"]})):
        got = [mas(what, {"localpart": user, **body}) for user in ("unknown", "closed")]
        check(got == [404, 400], f"{what}: is refused for an account that is not there, and for a deactivated one ({got})")
    st = mas("provision_user", {"localpart": "closed", "set_displayname": "New"})
    check(st == 400, f"nor is a deactivated account provisioned ({st})")
    st, account = hs.req("GET", "/_synapse/mas/query_user?localpart=closed", None, "provisioning")
    check((account["display_name"], account["is_deactivated"]) == ("closed", True), f"it is as it was ({account})")
    got = [mas("sync_devices", {"localpart": "closed", "devices": []}), mas("reactivate_user", {"localpart": "closed"}),
           mas("provision_user", {"localpart": "closed", "set_displayname": "New"}), mas("upsert_device", {"localpart": "closed", "device_id": "NEW"})]
    check(got == [200, 200, 200, 201], f"it loses devices, and gets them again when it is active again ({got})")
    st = mas("provision_user", {"localpart": "unknown"})
    check(st == 201, f"an account that is not there is made ({st})")


if __name__ == "__main__":
    run_lab(["mock"], run)
