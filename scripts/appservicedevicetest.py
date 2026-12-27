#!/usr/bin/env python3
"""Application services managing their users' devices (v1.17: MSC4190, MSC4326).

A bridge registers users in its namespace without UIA, creates devices for them with
`PUT /devices/{deviceId}`, acts as a given device with `?user_id=&device_id=`, and deletes
devices with `DELETE /devices/{deviceId}` and `POST /delete_devices` without
User-Interactive Authentication (it has no password to give). A device that the user does not
have gives 400 M_UNKNOWN_DEVICE and is not made (tracker #479). A normal user still needs UIA
to delete a device, and the access token of a user the bridge registered gives no appservice
powers (before 2026-11-28 it could act as any user in the namespace). The bridge cannot act as a
user of its namespace that was deactivated (tracker #153), locked or suspended. It acts as a user on
delayed events, profile fields, account data and media too (tracker #633).

    ASAROTON_BIN=target/debug/asaroton python3 scripts/appservicedevicetest.py
"""
import atexit, os, shutil, sys, tempfile, urllib.parse

from fedlab import SERVER_NAME, base, check, query, run_lab

AS_TOKEN = "as-token-of-the-device-bridge"
REG_DIR = tempfile.mkdtemp(prefix="fedlab-asdev-")
if "--keep" not in sys.argv:
    atexit.register(shutil.rmtree, REG_DIR, True)  # left behind on every run before
with open(os.path.join(REG_DIR, "bridge.yaml"), "w") as f:
    f.write(f"""id: devicebridge
url: http://127.0.0.1:9
as_token: {AS_TOKEN}
hs_token: hs-token-of-the-device-bridge
sender_localpart: devicebridgebot
namespaces:
  users:
    - exclusive: true
      regex: '@bridge_.*:{SERVER_NAME.replace(".", chr(92) + ".")}'
  aliases: []
  rooms: []
""")

q = lambda s: urllib.parse.quote(s, safe="")


def run(hs, peers):
    user = f"@bridge_alice:{SERVER_NAME}"
    as_user = f"user_id={q(user)}"

    print("-- registration without UIA")
    st, r = hs.req("POST", "/_matrix/client/v3/register", {"type": "m.login.application_service", "username": "bridge_alice"}, AS_TOKEN)
    check(st == 200 and r.get("user_id") == user, f"the bridge registers a user in its namespace ({st}, {r.get('user_id')})")

    print("-- devices created by the bridge")
    for dev in ("BRIDGEDEV1", "BRIDGEDEV2", "BRIDGEDEV3"):
        st, r = hs.req("PUT", f"/_matrix/client/v3/devices/{dev}?{as_user}", {"display_name": f"bridge {dev}"}, AS_TOKEN)
        check(st == 201, f"PUT /devices/{dev} creates the device, answered with 201 ({st}, {r})")
    st, r = hs.req("PUT", f"/_matrix/client/v3/devices/BRIDGEDEV1?{as_user}", {"display_name": "renamed"}, AS_TOKEN)
    check(st == 200, f"PUT on an existing device renames it, answered with 200 ({st}, {r})")
    st, r = hs.req("GET", f"/_matrix/client/v3/devices?{as_user}", None, AS_TOKEN)
    have = sorted(d["device_id"] for d in r.get("devices", []))
    check({"BRIDGEDEV1", "BRIDGEDEV2", "BRIDGEDEV3"} <= set(have), f"the user has them ({have})")
    st, r = hs.req("GET", f"/_matrix/client/v3/account/whoami?{as_user}&device_id=BRIDGEDEV1", None, AS_TOKEN)
    check(st == 200 and r.get("user_id") == user and r.get("device_id") == "BRIDGEDEV1",
          f"the bridge acts as one of them with ?device_id= ({st}, {r})")
    st, r = hs.req("POST", f"/_matrix/client/v3/keys/upload?{as_user}&device_id=BRIDGEDEV1", {}, AS_TOKEN)
    check(st == 200, f"also where a device is needed ({st}, {r.get('errcode')})")

    print("-- devices that do not exist")

    def devices(of):
        st, r = hs.req("GET", f"/_matrix/client/v3/devices?user_id={q(of)}", None, AS_TOKEN)
        return sorted(d["device_id"] for d in r["devices"])

    def refused(params):
        st, r = hs.req("GET", f"/_matrix/client/v3/account/whoami?{params}", None, AS_TOKEN)
        return st == 400 and r.get("errcode") == "M_UNKNOWN_DEVICE", f"({st}, {r.get('errcode')})"

    before = devices(user)
    other, bot = f"@bridge_other:{SERVER_NAME}", f"@devicebridgebot:{SERVER_NAME}"
    for params, what in [(f"{as_user}&device_id=NOSUCH", "one that nobody has"),
                         (f"{as_user}&org.matrix.msc3202.device_id=NOSUCH", "one by the older name of the parameter"),
                         (f"user_id={q(other)}&device_id=BRIDGEDEV1", "one of another user"),
                         ("device_id=NOSUCH", "one of the bridge's own user")]:
        ok, got = refused(params)
        check(ok, f"the bridge does not act as {what} {got}")
    st, r = hs.req("PUT", "/_matrix/client/v3/devices/BOTDEV", {}, AS_TOKEN)
    st2, r2 = hs.req("GET", "/_matrix/client/v3/account/whoami?device_id=BOTDEV", None, AS_TOKEN)
    check(st == 201 and st2 == 200 and r2.get("device_id") == "BOTDEV", f"its own user has one after PUT /devices, its first request ({st}, {st2}, {r2.get('device_id')})")
    have = devices(user), devices(other), devices(bot)
    check(have == (before, [], ["BOTDEV"]), f"and no others were made {have}")

    print("-- deleting them without UIA")
    st, r = hs.req("DELETE", f"/_matrix/client/v3/devices/BRIDGEDEV1?{as_user}", {}, AS_TOKEN)
    check(st == 200, f"DELETE /devices/BRIDGEDEV1 without auth succeeds for the bridge ({st}, {r})")
    st, r = hs.req("POST", f"/_matrix/client/v3/delete_devices?{as_user}", {"devices": ["BRIDGEDEV2", "BRIDGEDEV3"]}, AS_TOKEN)
    check(st == 200, f"POST /delete_devices without auth succeeds for the bridge ({st}, {r})")
    st, r = hs.req("GET", f"/_matrix/client/v3/devices?{as_user}", None, AS_TOKEN)
    left = sorted(d["device_id"] for d in r.get("devices", []))
    check(not ({"BRIDGEDEV1", "BRIDGEDEV2", "BRIDGEDEV3"} & set(left)), f"they are gone ({left})")
    ok, got = refused(f"{as_user}&device_id=BRIDGEDEV1")
    check(ok, f"and the bridge no longer acts as one {got}")

    print("-- a user's own token gives no appservice powers")
    st, r = hs.req("POST", "/_matrix/client/v3/register", {"type": "m.login.application_service", "username": "bridge_bob"}, AS_TOKEN)
    check(st == 200, f"the bridge registers a second user ({st})")
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.application_service",
                                                       "identifier": {"type": "m.id.user", "user": "bridge_alice"}}, AS_TOKEN)
    check(st == 200 and r.get("access_token"), f"the bridge logs in as its user ({st})")
    alice_token, alice_dev = r.get("access_token"), r.get("device_id")
    st, r = hs.req("GET", f"/_matrix/client/v3/account/whoami?{as_user}&device_id={q(alice_dev)}", None, AS_TOKEN)
    check(st == 200 and r.get("device_id") == alice_dev, f"and can act as the device of that login ({st})")
    st, r = hs.req("GET", f"/_matrix/client/v3/account/whoami?user_id={q('@bridge_bob:' + SERVER_NAME)}", None, alice_token)
    check(st == 200 and r.get("user_id") == user, f"with that user's token, ?user_id= does not act as another user ({st}, {r.get('user_id')})")
    st, r = hs.req("DELETE", f"/_matrix/client/v3/devices/{q(alice_dev)}", {}, alice_token)
    check(st == 401 and r.get("flows"), f"and deleting a device asks for UIA ({st}, {sorted(r)})")
    st, r = hs.req("POST", "/_matrix/client/v3/register", {"type": "m.login.application_service", "username": "bridge_carl"}, alice_token)
    check(st != 200, f"and it cannot register users as the appservice ({st}, {r.get('errcode')})")

    print("-- the bridge acts as its user on every endpoint")
    v3 = "/_matrix/client/v3"
    _, r = hs.req("POST", f"{v3}/createRoom?{as_user}", {}, AS_TOKEN)
    room = q(r["room_id"])
    st, r = hs.req("PUT", f"{v3}/rooms/{room}/delayed_event/m.room.message/t1?{as_user}",
                   {"delay_ms": 60000, "content": {"msgtype": "m.text", "body": "later"}}, AS_TOKEN)
    delay = r.get("delay_id")
    check(st == 200 and delay, f"it schedules a delayed event in the user's room, which its own user is not in ({st}, {r})")
    delayed = f"/_matrix/client/v1/delayed_events/{delay}"
    st, r = hs.req("GET", f"{delayed}?{as_user}", None, AS_TOKEN)
    st2, _ = hs.req("GET", delayed, None, AS_TOKEN)
    check(st == 200 and st2 == 404, f"which is the user's, not its own ({st}, {st2})")
    st, _ = hs.req("POST", f"{delayed}/send?{as_user}", {}, AS_TOKEN)
    _, r = hs.req("GET", f"{v3}/rooms/{room}/messages?dir=b&limit=1&{as_user}", None, AS_TOKEN)
    last = (r.get("chunk") or [{}])[0]
    check(st == 200 and last.get("sender") == user and last.get("content", {}).get("body") == "later",
          f"and is sent by the user ({st}, {last.get('sender')})")
    field = f"{v3}/profile/{q(user)}/org.example.shoe_size"
    st, r = hs.req("PUT", f"{field}?{as_user}", {"org.example.shoe_size": 42}, AS_TOKEN)
    _, r2 = hs.req("GET", field, None, AS_TOKEN)
    check(st == 200 and r2.get("org.example.shoe_size") == 42, f"it sets a field of the user's profile ({st}, {r}, {r2})")
    data = f"user/{q(user)}/account_data/org.example.note"
    hs.req("PUT", f"{v3}/{data}?{as_user}", {"a": 1}, AS_TOKEN)
    st, r = hs.req("DELETE", f"/_matrix/client/unstable/org.matrix.msc3391/{data}?{as_user}", None, AS_TOKEN)
    check(st == 200, f"it removes account data of the user ({st}, {r})")
    _, r = hs.req("POST", f"/_matrix/media/v3/upload?{as_user}", {"some": "file"}, AS_TOKEN)
    media = r["content_uri"].removeprefix("mxc://")
    st, r = hs.req("DELETE", f"/_matrix/client/unstable/org.matrix.msc2278/media/{media}?{as_user}", None, AS_TOKEN)
    st2, _ = hs.req("GET", f"/_matrix/client/v1/media/download/{media}", None, AS_TOKEN)
    check(st == 200 and st2 == 404, f"it deletes a file that the user uploaded ({st}, {r}, {st2})")
    st, r = hs.req("GET", f"/_matrix/client/v1/mutual_rooms?{as_user}", None, AS_TOKEN)
    check(st == 200 and r == {"joined": []}, f"where user_id is whom the request is about, it asks for itself ({st}, {r})")
    users, put = base("users"), lambda: hs.req("PUT", f"{field}?{as_user}", {"org.example.shoe_size": 43}, AS_TOKEN)
    for column, code in ("is_suspended", "M_USER_SUSPENDED"), ("is_locked", "M_USER_LOCKED"):
        query(f"UPDATE {users} SET {column} = true WHERE user_id = '{user}'")
        st, r = put()
        query(f"UPDATE {users} SET {column} = false WHERE user_id = '{user}'")
        check(r.get("errcode") == code, f"but not as one that may not act itself ({st}, {r.get('errcode')})")
    st, r = put()
    check(st == 200, f"until it may again ({st}, {r})")

    print("-- a deactivated user is not acted as")
    bob = f"@bridge_bob:{SERVER_NAME}"
    query(f"UPDATE {base('users')} SET is_deactivated = true WHERE user_id = '{bob}'")
    st, r = hs.req("GET", f"/_matrix/client/v3/account/whoami?user_id={q(bob)}", None, AS_TOKEN)
    check(st == 403 and r.get("errcode") == "M_USER_DEACTIVATED",
          f"the bridge cannot act as its deactivated user ({st}, {r.get('errcode')}; tracker #153)")
    st, r = hs.req("GET", f"/_matrix/client/v3/account/whoami?{as_user}", None, AS_TOKEN)
    check(st == 200 and r.get("user_id") == user, f"while it still acts as its other user ({st})")

    print("-- a normal user still needs UIA")
    carol, c = hs.register("carol")
    st, r = hs.req("GET", "/_matrix/client/v3/account/whoami", None, c)
    own = r.get("device_id")
    st, r = hs.req("DELETE", f"/_matrix/client/v3/devices/{q(own)}", {}, c)
    check(st == 401 and r.get("flows"), f"DELETE /devices without auth asks for UIA ({st}, {sorted(r)})")
    st, r = hs.req("POST", "/_matrix/client/v3/delete_devices", {"devices": [own]}, c)
    check(st == 401 and r.get("flows"), f"POST /delete_devices too ({st}, {sorted(r)})")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f'allowed_internal_ranges = ["127.0.0.0/8"]\n[appservices]\nregistration_dir = "{REG_DIR}"\n')
