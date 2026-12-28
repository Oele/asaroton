#!/usr/bin/env python3
"""How long the name of a device can be: 512 characters, as that of a user.

The lab: a homeserver that tells other servers the names of devices, with an application service and
later with an external authentication service, and a mock server with a user in a room with alice.

  * as long as that is taken whole, and shown to alice, to the users here and to other servers;
  * one longer is 400 `M_TOO_LARGE` and changes nothing: at a sign-in, a registration (no account is
    made), `PUT /devices`, a dehydrated device, for an application service, an administrator and the
    authentication service;
  * of a longer name from before there was a limit the first 512 characters are shown, to all of them;
  * another server can send what it likes: the device is there, with the beginning of its name.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/devicenamelimittest.py [--keep]     (--keep leaves the work directory and database)
"""
import atexit, json, os, shutil, sys, tempfile
from urllib.parse import quote

from fedlab import BACKEND, SERVER_NAME, base, changed, check, run_lab, wait_for
from remotedeviceliststest import DeviceServer
from roomadminfedtest import admin, ok

API = "/_matrix/client/v3"
ADMIN = "/_synapse/admin"
DEHYDRATED = "/_matrix/client/unstable/org.matrix.msc3814.v1/dehydrated_device"
NAME = "É" * 512
SERVICE = "as-token-of-the-service"
MAS = '[mas]\nenabled = true\nendpoint = "http://127.0.0.1:9"\nsecret = "provisioning"\n'

REG_DIR = tempfile.mkdtemp(prefix="fedlab-devicename-")
if "--keep" not in sys.argv:
    atexit.register(shutil.rmtree, REG_DIR, True)
with open(os.path.join(REG_DIR, "service.yaml"), "w") as f:
    json.dump({"id": "service", "url": None, "as_token": SERVICE, "hs_token": "hs-token-of-the-service",
               "sender_localpart": "servicebot", "namespaces": {"users": [{"exclusive": True, "regex": "@service_.*"}]}}, f)


def told(answer):
    return f"({answer[0]}, {answer[1].get('errcode')})"


def refused(answer):
    return (answer[0], answer[1].get("errcode")) == (400, "M_TOO_LARGE")


def size(name):
    return name and f"{len(name)} characters, {name[:3]}"


def run(hs, peers):
    mock = peers["mock"]
    server = DeviceServer(mock)
    _, access = admin(hs)
    alice, a = hs.register("alice")
    _, b = hs.register("bob")
    room = ok(hs, "POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11"}, a)["room_id"]
    rob = mock.join(hs.fed, room, "rob")

    def keys(device, **more):
        return {"user_id": alice, "device_id": device, "algorithms": ["m.olm.v1.curve25519-aes-sha2"], "keys": {f"curve25519:{device}": "c" + device, f"ed25519:{device}": "e" + device}, "signatures": {alice: {f"ed25519:{device}": "sig"}}, **more}

    def login(name, device, auth=None):
        body = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"}, "password": "pwpwpwpw"}
        return hs.req("POST", API + "/login", {**(auth or body), "device_id": device, "initial_device_display_name": name}, SERVICE if auth else None)

    def shown(device, token=a):
        """The name for its owner, for a user here and for another server."""
        here = ok(hs, "POST", API + "/keys/query", {"device_keys": {alice: []}}, b)["device_keys"][alice]
        there = mock.fed(hs.fed, "GET", f"/_matrix/federation/v1/user/devices/{quote(alice)}")[1]["devices"]
        return [ok(hs, "GET", f"{API}/devices/{device}", token=token).get("display_name"), here[device]["unsigned"].get("device_display_name"),
                *(d.get("device_display_name") for d in there if d["device_id"] == device)]

    print("-- clients")
    st, r = login(NAME, "PHONE")
    a = r["access_token"]
    ok(hs, "POST", API + "/keys/upload", {"device_keys": keys("PHONE")}, a)
    check(st == 200 and shown("PHONE", a) == [NAME] * 3, f"the longest there can be is taken at a sign-in, and shown whole ({[size(n) for n in shown('PHONE', a)]})")
    answer = login(NAME + "x", "TABLET")
    check(refused(answer), f"a sign-in with one longer is refused {told(answer)}")
    answer = hs.req("PUT", API + "/devices/PHONE", {"display_name": NAME + "x"}, a)
    check(refused(answer), f"and so is one longer for a device {told(answer)}")
    answer = hs.req("POST", API + "/register", {"username": "carol", "password": "pwpwpwpw", "initial_device_display_name": NAME + "x", "auth": {"type": "m.login.dummy"}})
    free = hs.req("GET", API + "/register/available?username=carol")[0]
    check(refused(answer) and free == 200, f"and a registration, and no account is made {told(answer)}, then {free}")

    def dehydrated(name):
        return hs.req("PUT", DEHYDRATED, {"device_id": "WAITS", "initial_device_display_name": name, "device_keys": keys("WAITS", dehydrated=True),
                                          "device_data": {"algorithm": "org.matrix.msc3814.v2", "device_pickle": "pickle", "nonce": "bm9uY2U"}}, a)

    answer = dehydrated(NAME + "x")
    check(refused(answer), f"and a dehydrated device {told(answer)}")
    devices = {d["device_id"] for d in ok(hs, "GET", API + "/devices", token=a)["devices"]}
    check(not {"TABLET", "WAITS"} & devices and shown("PHONE", a) == [NAME] * 3, f"nothing is changed by those ({len(devices)} devices)")
    answer = dehydrated(NAME)
    check(answer[0] == 200 and shown("WAITS", a) == [NAME] * 3, f"a dehydrated device can have the longest too {told(answer)}")

    print("-- an application service")
    ghost = f"@service_ghost:{SERVER_NAME}"
    as_ghost = f"?user_id={quote(ghost)}"
    answer = hs.req("POST", API + "/register", {"username": "service_ghost", "type": "m.login.application_service", "initial_device_display_name": NAME + "x"}, SERVICE)
    check(refused(answer), f"no user with one longer {told(answer)}")
    answer = hs.req("PUT", f"{API}/devices/NEW{as_ghost}", {"display_name": NAME + "x"}, SERVICE)
    # Its user is there now: acting as one is enough for that.
    made = ok(hs, "GET", f"{ADMIN}/v2/users/{quote(ghost)}/devices", token=access)["total"]
    check(refused(answer) and made == 0, f"no device with one longer {told(answer)}, {made} devices")
    answer = hs.req("PUT", f"{API}/devices/NEW{as_ghost}", {"display_name": NAME}, SERVICE)
    check(answer[0] == 201, f"but one with the longest {told(answer)}")
    answer = login(NAME + "x", "MORE", {"type": "m.login.application_service", "identifier": {"type": "m.id.user", "user": ghost}})
    check(refused(answer), f"and no sign-in with one longer {told(answer)}")

    print("-- an administrator")
    path = f"{ADMIN}/v2/users/{quote(alice)}/devices/PHONE"
    answer = hs.req("PUT", path, {"display_name": NAME + "x"}, access)
    check(refused(answer) and shown("PHONE", a) == [NAME] * 3, f"one longer is refused {told(answer)}")
    answer = hs.req("PUT", path, {"display_name": "Ann's phone"}, access)
    check(answer[0] == 200 and shown("PHONE", a) == ["Ann's phone"] * 3, f"a shorter one is taken {told(answer)}")

    print("-- another server")
    server.set(rob, "LONG", NAME + "x" * 100_000)
    server.set(rob, "ZERO", "Rob's\0 phone")
    names = {d: k.get("unsigned", {}).get("device_display_name") for d, k in ok(hs, "POST", API + "/keys/query", {"device_keys": {rob: []}}, a)["device_keys"][rob].items()}
    check(names == {"LONG": NAME, "ZERO": "Rob's phone"}, f"its user's devices are all there ({ {d: size(n) for d, n in names.items()} })")
    before = server.user(rob)["stream_id"]
    content = server.set(rob, "LATER", NAME + "y" * 50_000)
    st, _ = mock.fed(hs.fed, "PUT", "/_matrix/federation/v1/send/name1", {"origin": mock.name, "origin_server_ts": 1, "pdus": [], "edus": [{"edu_type": "m.device_list_update", "content": {**content, "prev_id": [before]}}]})
    asked = server.count()

    def later():
        got = ok(hs, "POST", API + "/keys/query", {"device_keys": {rob: []}}, a)["device_keys"][rob]
        return got.get("LATER", {}).get("unsigned", {}).get("device_display_name")

    check(st == 200 and wait_for(lambda: later() == NAME, 5) and server.count() == asked, f"so is one that it sends later ({st}, {size(later())})")

    print("-- a longer one from before")
    ok(hs, "PUT", API + "/devices/PHONE", {"display_name": NAME}, a)
    hs.stop()
    more = "x" * 5000
    longer = f"concat(display_name, '{more}')" if BACKEND == "mysql" else f"display_name || '{more}'"
    assert changed(f"UPDATE {base('devices')} SET display_name = {longer} WHERE device_id = 'PHONE'") == 1
    hs.start()
    check(shown("PHONE", a) == [NAME] * 3, f"its beginning is shown ({[size(n) for n in shown('PHONE', a)]})")
    listed = ok(hs, "GET", f"{ADMIN}/v2/users/{quote(alice)}/devices", token=access)["devices"]
    check(NAME in [d["display_name"] for d in listed] and all(len(d["display_name"] or "") <= 512 for d in listed), "to an administrator too")
    answer = login("Phone", "PHONE")
    check(answer[0] == 200 and shown("PHONE", answer[1]["access_token"]) == ["Phone"] * 3, f"the device can get another name {told(answer)}")

    print("-- an external authentication service")
    hs.stop()
    hs.extra_config += MAS
    hs.start()

    def mas(what, **body):
        return hs.req("POST", f"/_synapse/mas/{what}", {"localpart": "alice", "device_id": "PHONE", **body}, "provisioning")

    for what, body in (("upsert_device", {}), ("upsert_device", {"device_id": "NEW"}), ("update_device_display_name", {})):
        answers = [mas(what, display_name=NAME + more, **body) for more in ("x", "")]
        check(refused(answers[0]) and answers[1][0] in (200, 201), f"{what}: one longer is refused, the longest is not ({[told(answer) for answer in answers]})")


if __name__ == "__main__":
    run_lab(["mock"], run, extra_config=f'[appservices]\nregistration_dir = "{REG_DIR}"\n', federation_extra="share_device_names = true\n")
